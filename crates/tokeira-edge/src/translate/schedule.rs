//! Translation for Temporal schedule protobufs.
//!
//! Schedule transport has a deliberately lossy boundary: Temporal accepts
//! several authoring forms (`CalendarSpec`, cron strings, timezone data) while
//! the runtime stores one normalized form. These helpers make that normalization
//! explicit and keep unsupported schedule-action fields from leaking into the
//! runtime with surprising defaults.

use tokeira_kernel::deadline_after;

use prost_types::{Duration as ProtoDuration, Timestamp};
use time::{Duration, OffsetDateTime};
use tokeira_projection::VisibilityApi;
use tokeira_proto::{
    conversions::common::{
        headers_from_domain, headers_to_domain, is_temporal_nil_payload, memo_from_domain,
        memo_to_domain, payload_from_domain, payload_to_domain, payloads_from_domain,
        payloads_to_domain, search_attributes_from_domain, search_attributes_to_domain,
        search_attributes_without_nil_from_domain, task_queue_from_domain, to_proto_duration,
        to_proto_timestamp,
    },
    enums,
    public::temporal::api::{
        common::v1 as common,
        schedule::{v1 as proto_schedule, v1::schedule_action},
        sdk::v1 as sdk,
        workflow::v1 as workflow,
    },
    workflowservice,
};
use tokeira_runtime::schedule as domain;
use tokeira_types::{
    Memo, NamespaceId, RetryPolicy, SearchAttributes, TaskQueueName, WorkflowId, WorkflowType,
};
use tonic::Status;

use crate::{
    grpc::{
        payload_limits::{
            BLOB_SIZE_EXCEEDS_LIMIT, MEMO_SIZE_EXCEEDS_LIMIT, blob_exceeds_limit,
            go_map_entry_size, go_payload_map_size, go_payload_size, length_delimited_size,
            memo_exceeds_limit, memo_size_limit_error, string_field_size,
        },
        translate::{
            MAX_ID_LENGTH_LIMIT, exceeds_maximum_allowed_length, validate_user_task_queue,
        },
    },
    search_attribute_admission,
    text_admission::check_text,
};

/// v1.31.0 limits each repeated spec field in the ListSchedules memo view to
/// ten entries (`service/worker/scheduler/workflow.go:1151-1161 @ v1.31.0`).
const SCHEDULE_LIST_SPEC_FIELD_LIMIT: usize = 10;

/// A ListSchedules entry carries the last five recent actions and the first
/// five future action times (`RecentActionCountForList`,
/// `FutureActionCountForList`, `service/worker/scheduler/workflow.go:207-209,
/// 1218-1219 @ v1.32.0`). Describe keeps ten of each.
pub(crate) const SCHEDULE_LIST_ACTION_COUNT: usize = 5;

/// Describe shows ten future action times (`FutureActionCount`,
/// `service/worker/scheduler/workflow.go:206, 1155 @ v1.32.0`).
const SCHEDULE_DESCRIBE_ACTION_COUNT: usize = 10;

/// The most schedules one ListSchedules page holds (the default of
/// `frontend.visibilityMaxPageSize`, `common/dynamicconfig/constants.go:709-713
/// @ v1.32.0`). Tokeira keeps it as a constant rather than a setting.
pub(crate) const SCHEDULE_LIST_MAX_PAGE_SIZE: usize = 1000;

/// The page size a ListSchedules request gets. A size that is unset, below
/// one or over [`SCHEDULE_LIST_MAX_PAGE_SIZE`] becomes that maximum, with no
/// error (`service/frontend/workflow_handler.go:5101-5104 @ v1.32.0`). The cap
/// also bounds the next-time searches one page can make: one per schedule on
/// it, each held for the schedule's version until its first time arrives.
pub(crate) fn schedule_list_page_size(requested: i32) -> usize {
    match usize::try_from(requested) {
        Ok(size) if (1..=SCHEDULE_LIST_MAX_PAGE_SIZE).contains(&size) => size,
        _ => SCHEDULE_LIST_MAX_PAGE_SIZE,
    }
}

/// The future action times a ListSchedules entry shows: five, not
/// describe's ten (`FutureActionCountForList`,
/// `service/worker/scheduler/workflow.go:208, 1219 @ v1.32.0`). It asks the
/// search for no more than it shows.
pub(crate) fn list_future_action_times(
    entry: &domain::ScheduleEntry,
    now: OffsetDateTime,
) -> Vec<OffsetDateTime> {
    entry.future_action_times(now, SCHEDULE_LIST_ACTION_COUNT)
}

/// Run a schedule search on the blocking pool, holding one of the store's
/// search permits ([`domain::ScheduleStore::search_permit`]) while it runs.
///
/// A search for a calendar that fires rarely, or one with exclusions, can
/// walk toward 2100 and take long enough to stall the async worker it runs
/// on, and with it every call that worker serves. The permit bounds how
/// many such searches run at once. A deadline cancels a queued wait, but
/// a search that has started keeps its permit until it finishes, even if
/// the caller goes away.
pub(crate) async fn search_off_worker<T: Send + 'static>(
    store: &domain::ScheduleStore,
    search: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Status> {
    let permit = store.search_permit().await;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        search()
    })
    .await
    .map_err(search_failed)
}

/// Fill each listed schedule's future action times at `now`.
///
/// When any schedule on the page has no held answer
/// ([`domain::ScheduleEntry::held_future_action_times`]), the page's times
/// are found off the async worker ([`search_off_worker`]); a page whose
/// answers are all held is filled in place.
pub(crate) async fn fill_list_future_action_times(
    store: &domain::ScheduleStore,
    mut entries: Vec<domain::ScheduleEntry>,
    now: OffsetDateTime,
) -> Result<Vec<domain::ScheduleEntry>, Status> {
    let mut cold = false;
    for entry in &mut entries {
        match entry.held_future_action_times(now, SCHEDULE_LIST_ACTION_COUNT) {
            Some(times) => entry.info.future_action_times = times,
            None => cold = true,
        }
    }
    if !cold {
        return Ok(entries);
    }
    search_off_worker(store, move || {
        for entry in &mut entries {
            entry.info.future_action_times = list_future_action_times(entry, now);
        }
        entries
    })
    .await
}

/// The future action times describe shows at `now`, found off the async
/// worker ([`search_off_worker`]) unless the answer is held.
pub(crate) async fn describe_future_action_times(
    store: &domain::ScheduleStore,
    entry: &domain::ScheduleEntry,
    now: OffsetDateTime,
) -> Result<Vec<OffsetDateTime>, Status> {
    if let Some(times) = entry.held_future_action_times(now, SCHEDULE_DESCRIBE_ACTION_COUNT) {
        return Ok(times);
    }
    let entry = entry.clone();
    search_off_worker(store, move || {
        entry.future_action_times(now, SCHEDULE_DESCRIBE_ACTION_COUNT)
    })
    .await
}

fn search_failed(error: tokio::task::JoinError) -> Status {
    Status::internal(format!(
        "searching for the schedule's next action times failed: {error}"
    ))
}

/// The prefix of a V1 schedule's scheduler workflow ID
/// (`service/worker/scheduler/workflow.go:73 @ v1.32.0`). Tokeira runs no
/// scheduler workflow, but v1.32.0 checks every schedule ID with this prefix
/// so that a schedule stays within the workflow ID limit on either scheduler,
/// and Tokeira refuses the same IDs.
const SCHEDULER_WORKFLOW_ID_PREFIX: &str = "temporal-sys-scheduler:";

/// The suffix v1.32.0 appends to a start action's workflow ID before checking
/// its length, standing in for the start time a V1 scheduler appends to each
/// run's ID (`service/worker/scheduler/workflow.go:77 @ v1.32.0`).
const APPENDED_TIMESTAMP_FOR_VALIDATION: &str = "-2009-11-10T23:00:00Z";

/// `common.ScheduleNotesSizeLimit` (`common/constants.go:50 @ v1.32.0`),
/// compared with a pause or unpause note's length in bytes.
const SCHEDULE_NOTES_SIZE_LIMIT: usize = 1000;

/// `PreferProtoDataConverter` encodes a patch as one `binary/protobuf`
/// payload that names its message type (`common/sdk/converter.go:11-17
/// @ v1.32.0`; `converter/payload_converter.go:37-48` of the Go SDK v1.44.0
/// that v1.32.0 builds with).
const SCHEDULE_PATCH_MESSAGE_TYPE: &str = "temporal.api.schedule.v1.SchedulePatch";

/// The scheduler workflow's input on create and the update it is signalled
/// with, as the same converter names them
/// (`proto/internal/temporal/server/api/schedule/v1/message.proto:88-99
/// @ v1.32.0`).
const START_SCHEDULE_ARGS_MESSAGE_TYPE: &str = "temporal.server.api.schedule.v1.StartScheduleArgs";
const FULL_UPDATE_REQUEST_MESSAGE_TYPE: &str = "temporal.server.api.schedule.v1.FullUpdateRequest";

/// A v1.32.0 namespace ID as it is written into a scheduler's state: a UUID
/// in its 36-character text form.
const NAMESPACE_ID_TEXT_LEN: usize = 36;

/// The conflict token a v1.32.0 scheduler starts with
/// (`InitialConflictToken`, `service/worker/scheduler/workflow.go:90 @ v1.32.0`).
const INITIAL_CONFLICT_TOKEN: i64 = 1;

fn conversion_status(error: tokeira_proto::conversions::ProtoConversionError) -> Status {
    Status::invalid_argument(error.to_string())
}

/// v1.32.0's `ValidateWorkflowID` on a workflow ID the schedule derives
/// (`chasm/lib/workflow/validator.go:51-61 @ v1.32.0`). The derived IDs carry a
/// non-empty prefix or suffix, so only the length can refuse them; the
/// refusal reports the derived ID's length, for example
/// `WorkflowId exceeds maximum allowed length (1001/1000)`.
fn validate_schedule_workflow_id(workflow_id: &str) -> Result<(), Status> {
    if workflow_id.is_empty() {
        return Err(Status::invalid_argument(
            "WorkflowId is not set on request.",
        ));
    }
    if workflow_id.len() > MAX_ID_LENGTH_LIMIT {
        return Err(conversion_status(exceeds_maximum_allowed_length(
            "WorkflowId",
            workflow_id,
        )));
    }
    Ok(())
}

fn validate_schedule_request_id_length(request_id: &str) -> Result<(), Status> {
    if request_id.len() > MAX_ID_LENGTH_LIMIT {
        return Err(Status::invalid_argument("RequestId length exceeds limit."));
    }
    Ok(())
}

/// The fault `durationpb.Duration.CheckValid` finds in `value`, worded as Go's
/// protobuf runtime words it (`types/known/durationpb/duration.pb.go:200-244`
/// of google.golang.org/protobuf v1.36.11, which v1.32.0 builds with). Go
/// renders the duration with its text format, whose spacing varies between
/// builds; this renders the set fields separated by one space.
fn proto_duration_fault(value: &ProtoDuration) -> Option<String> {
    // 10,000 years of 365.25 days, the bound Go's runtime checks.
    const ABS_DURATION_SECONDS: i64 = 315_576_000_000;
    let fault = if value.seconds < -ABS_DURATION_SECONDS {
        "exceeds -10000 years"
    } else if value.seconds > ABS_DURATION_SECONDS {
        "exceeds +10000 years"
    } else if value.nanos <= -1_000_000_000 || value.nanos >= 1_000_000_000 {
        "has out-of-range nanos"
    } else if (value.seconds > 0 && value.nanos < 0) || (value.seconds < 0 && value.nanos > 0) {
        "has seconds and nanos with different signs"
    } else {
        return None;
    };
    let fields = [
        ("seconds", value.seconds),
        ("nanos", i64::from(value.nanos)),
    ]
    .into_iter()
    .filter(|(_, field)| *field != 0)
    .map(|(name, field)| format!("{name}:{field}"))
    .collect::<Vec<_>>()
    .join(" ");
    Some(format!("proto: duration ({fields}) {fault}"))
}

/// Compile only the spec here. Translating the whole request on create
/// would let schedule attributes or the initial patch mask a bad action
/// (service/frontend/workflow_handler.go:3851-3871,3649-3669 @ v1.32.0).
fn validate_schedule_spec(spec: Option<&proto_schedule::ScheduleSpec>) -> Result<(), Status> {
    let Some(spec) = spec else {
        return Ok(());
    };
    // A malformed protobuf duration takes precedence over compiler errors
    // (service/frontend/workflow_handler.go:6924-6943 @ v1.32.0).
    for interval in &spec.interval {
        for (field, value) in [("interval", &interval.interval), ("phase", &interval.phase)] {
            if let Some(fault) = value.as_ref().and_then(proto_duration_fault) {
                return Err(Status::invalid_argument(format!(
                    "Invalid schedule spec: {field} is not a valid duration: {fault}"
                )));
            }
        }
    }
    // Check ranges before conversion so a missing interval gets the scheduler's
    // "interval is too small" error (service/worker/scheduler/spec.go:255-267 @ v1.32.0).
    validate_schedule_spec_ranges(spec)?;
    schedule_spec_to_domain(spec.clone()).map_err(|err| {
        Status::invalid_argument(format!("Invalid schedule spec: {}", err.message()))
    })?;
    validate_schedule_time_zone(spec)
}

/// The refusals v1.32.0 makes when it compiles a spec whose durations are
/// valid, in its order: each structured calendar's ranges and comment, then
/// each interval (`canonicalizeSpec`, `validateStructuredCalendar`,
/// `validateInterval`, `service/worker/scheduler/spec.go:199-270`; refused as
/// `INVALID_ARGUMENT` `Invalid schedule spec: ...` by
/// `canonicalizeScheduleSpec`, `service/frontend/workflow_handler.go:6935-6938
/// @ v1.32.0`).
///
/// The structured calendars it checks are the request's own, then those it
/// parses from `calendar` and from `cron_string` entries, in that order. A
/// parsed calendar's ranges always lie in their fields' ranges, so only its
/// comment can fail. Exclusion calendars are not checked. For example, an
/// hour range of 25 to 26 with a step of -1 is refused with
/// `Invalid schedule spec: invalid calendar spec: Hour Start is not in range
/// [0-23], Hour End is before Start or not in range [0-23], Hour has invalid
/// Step`, and an interval of half a second with `Invalid schedule spec:
/// interval is too small`.
fn validate_schedule_spec_ranges(spec: &proto_schedule::ScheduleSpec) -> Result<(), Status> {
    const MAX_COMMENT_LEN: usize = 200;
    let refuse = |message: String| {
        Err(Status::invalid_argument(format!(
            "Invalid schedule spec: {message}"
        )))
    };
    let comment_fault =
        |comment: &str| (comment.len() > MAX_COMMENT_LEN).then(|| "comment is too long".to_owned());
    for calendar in &spec.structured_calendar {
        let mut faults = Vec::new();
        for (ranges, field, min, max) in [
            (&calendar.second, "Second", 0, 59),
            (&calendar.minute, "Minute", 0, 59),
            (&calendar.hour, "Hour", 0, 23),
            (&calendar.day_of_month, "DayOfMonth", 1, 31),
            (&calendar.month, "Month", 1, 12),
            (&calendar.year, "Year", 2000, 2100),
            (&calendar.day_of_week, "DayOfWeek", 0, 6),
        ] {
            for range in ranges {
                if range.start < min || range.start > max {
                    faults.push(format!("{field} Start is not in range [{min}-{max}]"));
                }
                if range.end != 0 && (range.end < range.start || range.end > max) {
                    faults.push(format!(
                        "{field} End is before Start or not in range [{min}-{max}]"
                    ));
                }
                if range.step < 0 {
                    faults.push(format!("{field} has invalid Step"));
                }
            }
        }
        faults.extend(comment_fault(&calendar.comment));
        if !faults.is_empty() {
            return refuse(format!("invalid calendar spec: {}", faults.join(", ")));
        }
    }
    let parsed_comments = spec
        .calendar
        .iter()
        .map(|calendar| calendar.comment.as_str())
        .chain(
            spec.cron_string
                .iter()
                .filter_map(|cron| cron_comment(cron)),
        );
    for comment in parsed_comments {
        if let Some(fault) = comment_fault(comment) {
            return refuse(format!("invalid calendar spec: {fault}"));
        }
    }
    for interval in &spec.interval {
        // Go reads each duration as int64 nanoseconds, which saturates.
        let nanos = |value: Option<&ProtoDuration>| {
            value.map_or(0, |value| {
                (i128::from(value.seconds) * 1_000_000_000 + i128::from(value.nanos))
                    .clamp(i128::from(i64::MIN), i128::from(i64::MAX))
            })
        };
        let (every, phase) = (
            nanos(interval.interval.as_ref()),
            nanos(interval.phase.as_ref()),
        );
        if every < 1_000_000_000 {
            return refuse("interval is too small".to_owned());
        }
        if phase < 0 {
            return refuse("phase is negative".to_owned());
        }
        if phase >= every {
            return refuse("phase cannot be greater than Interval".to_owned());
        }
    }
    Ok(())
}

/// The comment v1.32.0 keeps on the calendar it parses from a cron string:
/// the trimmed text after the first `#`, once a leading `TZ=` or `CRON_TZ=`
/// zone is cut off. An `@every` string makes an interval, which has none
/// (`parseCronString`, `service/worker/scheduler/calendar.go:241-266 @ v1.32.0`).
fn cron_comment(cron: &str) -> Option<&str> {
    let mut cron = cron.trim();
    if cron.starts_with("TZ=") || cron.starts_with("CRON_TZ=") {
        cron = cron.split_once(' ')?.1;
    }
    let (body, comment) = cron.split_once('#').unwrap_or((cron, ""));
    (!body.trim().starts_with("@every")).then(|| comment.trim())
}

/// The checks v1.32.0 makes on a schedule's start-workflow action, in its
/// order: the workflow ID with a start time appended, the workflow type, the
/// task queue, the three timeouts, no cron schedule, and no ID reuse policy
/// but `ALLOW_DUPLICATE` (`validateStartWorkflowArgsForSchedule`,
/// `service/frontend/workflow_handler.go:3928-3984 @ v1.32.0`). Create and
/// update make these checks before admitting the action's search attributes.
/// An absent action passes them.
fn validate_start_workflow_args_for_schedule(
    start: Option<&workflow::NewWorkflowExecutionInfo>,
) -> Result<(), Status> {
    let Some(start) = start else {
        return Ok(());
    };
    validate_schedule_workflow_id(&format!(
        "{}{APPENDED_TIMESTAMP_FOR_VALIDATION}",
        start.workflow_id
    ))?;
    let workflow_type = start
        .workflow_type
        .as_ref()
        .map(|workflow_type| workflow_type.name.as_str())
        .unwrap_or_default();
    if workflow_type.is_empty() {
        return Err(Status::invalid_argument(
            "WorkflowType is not set on request.",
        ));
    }
    if workflow_type.len() > MAX_ID_LENGTH_LIMIT {
        return Err(Status::invalid_argument(
            "WorkflowType length exceeds limit.",
        ));
    }
    validate_user_task_queue(start.task_queue.as_ref()).map_err(conversion_status)?;
    crate::grpc::translate::validate_start_durations(
        start.workflow_execution_timeout.as_ref(),
        start.workflow_run_timeout.as_ref(),
        start.workflow_task_timeout.as_ref(),
        None,
    )
    .map_err(conversion_status)?;
    if !start.cron_schedule.is_empty() {
        return Err(Status::invalid_argument(
            "Scheduled workflow must not contain CronSchedule",
        ));
    }
    if start.workflow_id_reuse_policy != enums::WorkflowIdReusePolicy::Unspecified as i32
        && start.workflow_id_reuse_policy != enums::WorkflowIdReusePolicy::AllowDuplicate as i32
    {
        return Err(Status::invalid_argument(
            "Scheduled workflow must not contain WorkflowIDReusePolicy",
        ));
    }
    Ok(())
}

/// The schedule stores its IDs and the action's workflow ID and type as text
/// that cannot hold NUL. v1.32.0 accepts NUL there, so these Tokeira checks
/// follow every check it makes, the search attribute names included.
fn check_schedule_text(
    schedule_id: &str,
    request_id: &str,
    start: Option<&workflow::NewWorkflowExecutionInfo>,
) -> Result<(), Status> {
    check_text("ScheduleId", schedule_id).map_err(Status::invalid_argument)?;
    check_text("RequestId", request_id).map_err(Status::invalid_argument)?;
    if let Some(start) = start {
        check_text("WorkflowId", &start.workflow_id).map_err(Status::invalid_argument)?;
        let workflow_type = start
            .workflow_type
            .as_ref()
            .map_or("", |workflow_type| workflow_type.name.as_str());
        check_text("WorkflowType", workflow_type).map_err(Status::invalid_argument)?;
    }
    Ok(())
}

fn start_workflow_action(
    schedule: Option<&proto_schedule::Schedule>,
) -> Option<&workflow::NewWorkflowExecutionInfo> {
    match schedule?.action.as_ref()?.action.as_ref()? {
        schedule_action::Action::StartWorkflow(start) => Some(start),
    }
}

/// The action has its own attributes, independent of the scheduler workflow's.
pub(crate) fn start_workflow_action_mut(
    schedule: Option<&mut proto_schedule::Schedule>,
) -> Option<&mut workflow::NewWorkflowExecutionInfo> {
    let schedule_action::Action::StartWorkflow(start) =
        schedule?.action.as_mut()?.action.as_mut()?;
    Some(start)
}

/// Borrow the authored map for namespace admission. The scheduler input
/// still needs its wire size, including clears and any client metadata
/// (service/frontend/workflow_handler.go:3666-3680,3971-3978,4732-4747 @ v1.32.0).
fn action_attributes(
    schedule: Option<&proto_schedule::Schedule>,
) -> Option<&common::SearchAttributes> {
    start_workflow_action(schedule)?.search_attributes.as_ref()
}

/// Workflow-backed creation overwrites any supplied division before mapping.
/// Its JSON payload counts toward both the key and byte limits, even when
/// the client supplied no attributes (service/frontend/workflow_handler.go:3641-3655,
/// service/worker/scheduler/fx.go:27 and common/payload/payload.go:20-23,66-81 @ v1.32.0).
fn create_attributes(attributes: Option<common::SearchAttributes>) -> common::SearchAttributes {
    let mut sent = attributes.unwrap_or_default();
    sent.indexed_fields.insert(
        "TemporalNamespaceDivision".into(),
        common::Payload {
            metadata: [("encoding".into(), b"json/plain".to_vec())].into(),
            data: br#""TemporalScheduler""#.to_vec(),
            ..Default::default()
        },
    );
    sent
}

/// The scheduler workflow's private fields do not appear in Describe or List.
/// Keep only the public view in the schedule store, which has no backing
/// workflow (service/frontend/workflow_handler.go:4556-4568,6962-6980 @ v1.32.0).
fn public_attributes(mut attributes: SearchAttributes) -> SearchAttributes {
    for key in [
        "TemporalNamespaceDivision",
        "TemporalSchedulePaused",
        "TemporalScheduleInfoJSON",
        "BinaryChecksums",
        "BuildIds",
    ] {
        attributes.0.remove(key);
    }
    attributes
}

/// A schedule and the workflow it starts have independent attribute maps.
/// Keep their admitted values so translation uses the same namespace types
/// that determined admission, even if a registration changes meanwhile.
#[derive(Debug)]
pub(crate) struct ScheduleAttributes {
    schedule: SearchAttributes,
    start: SearchAttributes,
}

async fn admit_attributes(
    visibility: &dyn VisibilityApi,
    namespace_id: NamespaceId,
    namespace: &str,
    attributes: Option<&common::SearchAttributes>,
) -> Result<SearchAttributes, Status> {
    let Some(attributes) = attributes else {
        return Ok(SearchAttributes::default());
    };
    let lookup =
        search_attribute_admission::admit(visibility, namespace_id, namespace, Some(attributes))
            .await?;
    search_attribute_admission::to_stored(attributes, &lookup).map_err(Status::invalid_argument)
}

/// CreateSchedule's checks before attribute admission, in v1.32.0's order:
/// the scheduler workflow ID the
/// schedule ID makes, a request ID that is set and within the ID limit, the
/// spec's durations, ranges, compilation and time zone, then the start action
/// (`service/frontend/workflow_handler.go:3812-3863 @ v1.32.0`).
///
/// For example a 978-byte schedule ID is refused with
/// `INVALID_ARGUMENT` `"WorkflowId exceeds maximum allowed length (1001/1000)"`,
/// whatever else the request holds.
pub fn validate_create_schedule_request(
    request: &workflowservice::CreateScheduleRequest,
) -> Result<(), Status> {
    validate_schedule_workflow_id(&format!(
        "{SCHEDULER_WORKFLOW_ID_PREFIX}{}",
        request.schedule_id
    ))?;
    if request.request_id.is_empty() {
        return Err(Status::invalid_argument("RequestId is not set on request."));
    }
    validate_schedule_request_id_length(&request.request_id)?;
    let schedule = request.schedule.as_ref();
    validate_schedule_spec(schedule.and_then(|schedule| schedule.spec.as_ref()))?;
    validate_start_workflow_args_for_schedule(start_workflow_action(schedule))
}

/// Admit both maps once, after compiling the spec. Only the action's
/// original wire map contributes to the scheduler input size
/// (service/frontend/workflow_handler.go:3641-3655,3666-3680,3854-3861 @ v1.32.0).
pub(crate) async fn admit_create_schedule_request(
    visibility: &dyn VisibilityApi,
    namespace_id: NamespaceId,
    request: &mut workflowservice::CreateScheduleRequest,
) -> Result<ScheduleAttributes, Status> {
    validate_create_schedule_request(request)?;
    let start = admit_attributes(
        visibility,
        namespace_id,
        &request.namespace,
        action_attributes(request.schedule.as_ref()),
    )
    .await?;
    let fields = create_attributes(request.search_attributes.take());
    let schedule =
        admit_attributes(visibility, namespace_id, &request.namespace, Some(&fields)).await?;
    // Building the initial memo with negative capacity panics before
    // history checks the input. Refuse the invalid count at that point
    // to identify the field that needs correcting
    // (service/frontend/workflow_handler.go:3681-3698, 3817, 6997-6999,
    // service/worker/scheduler/workflow.go:1127-1134,
    // 1219, 1732-1744 and common/log/panic.go:15-27 @ v1.32.0).
    if request
        .schedule
        .as_ref()
        .and_then(|s| s.state.as_ref())
        .is_some_and(|state| state.limited_actions && state.remaining_actions < 0)
    {
        return Err(Status::invalid_argument(
            "Remaining actions cannot be negative when actions are limited.",
        ));
    }
    validate_create_payload(request)?;
    Ok(ScheduleAttributes {
        schedule: public_attributes(schedule),
        start,
    })
}

/// History checks the scheduler input after both attribute maps have passed
/// admission (service/frontend/workflow_handler.go:3649-3680,3854-3871 and
/// service/history/api/create_workflow_util.go:233-245,310-318 @ v1.32.0).
fn validate_create_payload(request: &workflowservice::CreateScheduleRequest) -> Result<(), Status> {
    if blob_exceeds_limit(start_schedule_args_size(request)?, "CreateSchedule") {
        return Err(Status::invalid_argument(BLOB_SIZE_EXCEEDS_LIMIT));
    }
    Ok(())
}

/// CreateSchedule's last check: the scheduler workflow's initial memo
/// ([`InitialMemoSize`]) against the memo size limit, which v1.32.0 checks
/// as history starts that workflow, after its input
/// (`ValidateStart`, `service/history/api/create_workflow_util.go:247-260
/// @ v1.32.0`), refusing with `INVALID_ARGUMENT` `"Memo size exceeds
/// limit."`.
///
/// The memo holds up to five future action times, and only a search can
/// find them. A memo over the limit without them, or within it with the
/// largest times there can be, is judged without one; only a memo within a
/// few dozen bytes of the limit waits for a search, made off the async
/// worker under a search permit ([`search_off_worker`]) as describe's is.
pub(crate) async fn validate_create_schedule_memo(
    store: &domain::ScheduleStore,
    measure: &InitialMemoSize,
    entry: &domain::ScheduleEntry,
    now: OffsetDateTime,
) -> Result<(), Status> {
    let count = if entry.state.limited_actions {
        SCHEDULE_LIST_ACTION_COUNT.min(usize::try_from(entry.state.remaining_actions).unwrap_or(0))
    } else {
        SCHEDULE_LIST_ACTION_COUNT
    };
    let fewest = measure.with_times(&[]);
    let most = measure.at_most(count);
    // Above the warning limit the size is logged; judged without a search
    // it is logged as its bound, within about 70 bytes of the exact size.
    let size = if fewest > memo_size_limit_error() {
        fewest
    } else if most <= memo_size_limit_error() {
        most
    } else {
        let entry = entry.clone();
        let times = search_off_worker(store, move || {
            entry.future_action_times(now, SCHEDULE_LIST_ACTION_COUNT)
        })
        .await?;
        let times: Vec<_> = times.into_iter().map(to_proto_timestamp).collect();
        measure.with_times(&times)
    };
    if memo_exceeds_limit(size, "CreateSchedule") {
        return Err(Status::invalid_argument(MEMO_SIZE_EXCEEDS_LIMIT));
    }
    Ok(())
}

/// Attribute validation follows the action's other checks and precedes
/// even the spec durations on update (service/frontend/workflow_handler.go:4643-4662 @ v1.32.0).
fn validate_update_action(request: &workflowservice::UpdateScheduleRequest) -> Result<(), Status> {
    validate_schedule_request_id_length(&request.request_id)?;
    validate_start_workflow_args_for_schedule(start_workflow_action(request.schedule.as_ref()))
}

/// Update compiles the spec after action admission and before the payload
/// size and memo checks (service/frontend/workflow_handler.go:4649-4694 @ v1.32.0).
fn validate_update_after_action(
    request: &workflowservice::UpdateScheduleRequest,
) -> Result<(), Status> {
    let schedule = request.schedule.as_ref();
    validate_schedule_spec(schedule.and_then(|schedule| schedule.spec.as_ref()))
}

/// Update admits the action before compiling the spec and the schedule
/// afterwards. Keep both wire maps intact for the signal size check
/// (service/frontend/workflow_handler.go:4643-4681,4732-4758 @ v1.32.0).
pub(crate) async fn admit_update_schedule_request(
    visibility: &dyn VisibilityApi,
    namespace_id: NamespaceId,
    request: &workflowservice::UpdateScheduleRequest,
) -> Result<ScheduleAttributes, Status> {
    validate_update_action(request)?;
    let start = admit_attributes(
        visibility,
        namespace_id,
        &request.namespace,
        action_attributes(request.schedule.as_ref()),
    )
    .await?;
    validate_update_after_action(request)?;
    let schedule = admit_attributes(
        visibility,
        namespace_id,
        &request.namespace,
        request.search_attributes.as_ref(),
    )
    .await?;
    // An update builds no initial memo. A negative limited count
    // prevents scheduled starts until a later update corrects it
    // (service/worker/scheduler/workflow.go:751-773,1003-1012 @ v1.32.0).
    validate_update_payload(request)?;
    Ok(ScheduleAttributes {
        schedule: public_attributes(schedule),
        start,
    })
}

/// An invalid schedule attribute takes precedence even over a missing
/// action at the size check (service/frontend/workflow_handler.go:4664-4696 @ v1.32.0).
fn validate_update_payload(request: &workflowservice::UpdateScheduleRequest) -> Result<(), Status> {
    let Some(start) = start_workflow_action(request.schedule.as_ref()) else {
        return Err(Status::invalid_argument(
            "Only StartWorkflow action is supported for schedules",
        ));
    };
    let payload_size = request
        .memo
        .as_ref()
        .map_or(0, |memo| go_payload_map_size(&memo.fields))
        + start.input.as_ref().map_or(0, go_payloads_size);
    if blob_exceeds_limit(payload_size, "UpdateSchedule") {
        return Err(Status::invalid_argument(BLOB_SIZE_EXCEEDS_LIMIT));
    }
    // Workflow-backed schedules reject every memo update, an explicitly empty
    // memo included (`service/frontend/workflow_handler.go:4693-4696
    // @ v1.32.0`).
    if request.memo.is_some() {
        return Err(Status::failed_precondition(
            "memo updates are not supported on workflow-backed schedules",
        ));
    }
    if blob_exceeds_limit(full_update_request_size(request)?, "UpdateSchedule") {
        return Err(Status::invalid_argument(BLOB_SIZE_EXCEEDS_LIMIT));
    }
    check_schedule_text(&request.schedule_id, &request.request_id, Some(start))
}

/// Refuse a time zone v1.32.0 cannot load, with its text, as it compiles
/// the spec after the ranges and intervals pass
/// ([`domain::check_schedule_time_zone`]). A spec that carries its own zone
/// data is read from that data, and its name is not looked up
/// (`service/worker/scheduler/spec.go:272-275 @ v1.32.0`); data Go cannot
/// read is refused ([`domain::check_schedule_time_zone_data`]). Go decodes
/// an empty bytes field as no data, so empty data reads as none.
///
/// For example a spec in `Mars/Olympus` is refused with `INVALID_ARGUMENT`
/// `"Invalid schedule spec: unknown time zone Mars/Olympus"`, and one whose
/// zone data does not begin `TZif` with `"Invalid schedule spec: malformed
/// time zone information"`.
fn validate_schedule_time_zone(spec: &proto_schedule::ScheduleSpec) -> Result<(), Status> {
    if spec.timezone_data.is_empty() {
        domain::check_schedule_time_zone(&spec.timezone_name)
    } else {
        domain::check_schedule_time_zone_data(&spec.timezone_data)
    }
    .map_err(|error| Status::invalid_argument(format!("Invalid schedule spec: {error}")))
}

/// The size v1.32.0 checks against the blob size limit as history starts a
/// new schedule's scheduler workflow: its input, one payload holding
/// `StartScheduleArgs` (`createScheduleWorkflow`,
/// `service/frontend/workflow_handler.go:3666-3680`; `ValidateStart`,
/// `service/history/api/create_workflow_util.go:233-245, 310-318 @ v1.32.0`).
/// The arguments hold the schedule with its spec in canonical form, the
/// initial patch, and a state naming the namespace, its ID, the schedule ID
/// and the first conflict token.
///
/// The size is computed as v1.32.0's Go encoding gives it
/// ([`canonical_schedule_size`]), without building the arguments. The
/// namespace ID is counted at a UUID's length, which is what v1.32.0's
/// namespace IDs have.
fn start_schedule_args_size(
    request: &workflowservice::CreateScheduleRequest,
) -> Result<usize, Status> {
    let schedule = canonical_schedule_size(request.schedule.as_ref())?;
    let state = string_field_size(1, request.namespace.len())
        + string_field_size(2, NAMESPACE_ID_TEXT_LEN)
        + string_field_size(8, request.schedule_id.len())
        + prost::encoding::int64::encoded_len(7, &INITIAL_CONFLICT_TOKEN);
    let arguments = length_delimited_size(1, schedule)
        + request
            .initial_patch
            .as_ref()
            .map_or(0, |patch| prost::encoding::message::encoded_len(3, patch))
        + length_delimited_size(4, state);
    Ok(proto_payloads_size(
        START_SCHEDULE_ARGS_MESSAGE_TYPE,
        arguments,
    ))
}

/// The size v1.32.0 checks against the blob size limit before it signals a
/// schedule's scheduler workflow with an update: one payload holding
/// `FullUpdateRequest`, with the schedule's spec in canonical form, the
/// conflict token read as a number, and the search attributes
/// (`updateScheduleWorkflow`,
/// `service/frontend/workflow_handler.go:4732-4758 @ v1.32.0`). It is
/// computed as [`start_schedule_args_size`] is.
fn full_update_request_size(
    request: &workflowservice::UpdateScheduleRequest,
) -> Result<usize, Status> {
    // v1.32.0 reads the first 8 bytes of a token as a big-endian number,
    // and sends none for a shorter token (`:4736-4738`).
    let conflict_token = request
        .conflict_token
        .get(..8)
        .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
        .map_or(0, i64::from_be_bytes);
    let update = length_delimited_size(1, canonical_schedule_size(request.schedule.as_ref())?)
        + if conflict_token == 0 {
            0
        } else {
            prost::encoding::int64::encoded_len(2, &conflict_token)
        }
        + request.search_attributes.as_ref().map_or(0, |attributes| {
            length_delimited_size(3, go_payload_map_size(&attributes.indexed_fields))
        });
    Ok(proto_payloads_size(
        FULL_UPDATE_REQUEST_MESSAGE_TYPE,
        update,
    ))
}

/// The encoded length of a schedule after v1.32.0 puts its spec in canonical
/// form ([`go_canonical_spec`]), as Go's encoding gives it: the action's
/// payloads, memo, search attributes and header are measured as Go writes
/// their maps ([`go_payload_size`]). The spec, policies and state hold no
/// map, so prost encodes them to the same length.
fn canonical_schedule_size(schedule: Option<&proto_schedule::Schedule>) -> Result<usize, Status> {
    let spec = go_canonical_spec(schedule.and_then(|schedule| schedule.spec.as_ref()))?;
    let other_fields = schedule.map_or(0, |schedule| {
        schedule.action.as_ref().map_or(0, |action| {
            length_delimited_size(2, go_schedule_action_size(action))
        }) + schedule.policies.as_ref().map_or(0, |policies| {
            prost::encoding::message::encoded_len(3, policies)
        }) + schedule
            .state
            .as_ref()
            .map_or(0, |state| prost::encoding::message::encoded_len(4, state))
    });
    Ok(prost::encoding::message::encoded_len(1, &spec) + other_fields)
}

/// A spec in the canonical form v1.32.0 gives it before it measures, stores
/// or lists it: an absent spec as an empty one, and each `CalendarSpec`,
/// excluded `CalendarSpec` and cron string as the structured calendar it
/// parses to, after the structured calendars the request gave
/// (`canonicalizeScheduleSpec`,
/// `service/frontend/workflow_handler.go:6924-6943`; `canonicalizeSpec`,
/// `service/worker/scheduler/spec.go:143-214 @ v1.32.0`). Each is first
/// checked by Tokeira's own parse, whose refusals stand; the calendar
/// measured is the one v1.32.0's parse writes ([`go_form_calendar`]), not
/// Tokeira's.
fn go_canonical_spec(
    spec: Option<&proto_schedule::ScheduleSpec>,
) -> Result<proto_schedule::ScheduleSpec, Status> {
    let mut spec = spec.cloned().unwrap_or_default();
    #[allow(deprecated)]
    let parsed = std::mem::take(&mut spec.calendar);
    for calendar in parsed {
        compile_calendar_spec(calendar.clone())?;
        spec.structured_calendar.push(go_form_calendar(&calendar));
    }
    #[allow(deprecated)]
    let parsed = std::mem::take(&mut spec.exclude_calendar);
    for calendar in parsed {
        compile_calendar_spec(calendar.clone())?;
        spec.exclude_structured_calendar
            .push(go_form_calendar(&calendar));
    }
    for cron in std::mem::take(&mut spec.cron_string) {
        compile_cron_string(&cron)?;
        spec.structured_calendar.push(go_form_cron(&cron));
    }
    Ok(spec)
}

/// How v1.32.0's parse reads a calendar field.
#[derive(Clone, Copy, PartialEq, Eq)]
enum GoField {
    Plain,
    /// 0 to 7, where 7 is Sunday again.
    DayOfWeek,
    /// `*` is every year, written as no ranges.
    Year,
}

/// The structured calendar v1.32.0's parse writes for `calendar`
/// (`parseCalendarToStructured`, `service/worker/scheduler/calendar.go:215-239
/// @ v1.32.0`), for a calendar Tokeira's parse accepts.
fn go_form_calendar(
    calendar: &proto_schedule::CalendarSpec,
) -> proto_schedule::StructuredCalendarSpec {
    proto_schedule::StructuredCalendarSpec {
        second: go_form_ranges(&calendar.second, "0", 0, 59, GoField::Plain),
        minute: go_form_ranges(&calendar.minute, "0", 0, 59, GoField::Plain),
        hour: go_form_ranges(&calendar.hour, "0", 0, 23, GoField::Plain),
        day_of_month: go_form_ranges(&calendar.day_of_month, "*", 1, 31, GoField::Plain),
        month: go_form_ranges(&calendar.month, "*", 1, 12, GoField::Plain),
        year: go_form_ranges(&calendar.year, "*", 2000, 2100, GoField::Year),
        day_of_week: go_form_ranges(&calendar.day_of_week, "*", 0, 7, GoField::DayOfWeek),
        comment: calendar.comment.clone(),
    }
}

/// The structured calendar v1.32.0's parse writes for a cron string Tokeira's
/// parse accepts: the comment after `#`, a named schedule as the five fields
/// it stands for, and five, six or seven fields as a calendar whose missing
/// second and year take their defaults (`parseCronString`,
/// `handlePredefinedCronStrings`, `calendar.go:241-342 @ v1.32.0`).
fn go_form_cron(cron: &str) -> proto_schedule::StructuredCalendarSpec {
    let (expression, comment) = cron.split_once('#').unwrap_or((cron, ""));
    let expression = match expression.trim() {
        "@yearly" | "@annually" => "0 0 1 1 *",
        "@monthly" => "0 0 1 * *",
        "@weekly" => "0 0 * * 0",
        "@daily" | "@midnight" => "0 0 * * *",
        "@hourly" => "0 * * * *",
        other => other,
    };
    let mut calendar = proto_schedule::CalendarSpec {
        comment: comment.trim().to_owned(),
        ..Default::default()
    };
    let fields: Vec<&str> = expression.split_whitespace().collect();
    let (second, rest) = match fields.as_slice() {
        [second, rest @ ..] if fields.len() == 7 => (*second, rest),
        rest => ("", rest),
    };
    calendar.second = second.to_owned();
    if let [minute, hour, day_of_month, month, day_of_week, year @ ..] = rest {
        calendar.minute = (*minute).to_owned();
        calendar.hour = (*hour).to_owned();
        calendar.day_of_month = (*day_of_month).to_owned();
        calendar.month = (*month).to_owned();
        calendar.day_of_week = (*day_of_week).to_owned();
        calendar.year = year
            .first()
            .map_or_else(String::new, |year| (*year).to_owned());
    }
    go_form_calendar(&calendar)
}

/// The ranges v1.32.0's `makeRange` writes for one field
/// (`calendar.go:409-500 @ v1.32.0`): an empty field takes `default`; a year
/// of `*` is no ranges; a single value with a step runs to the field's
/// maximum; a day of the week that reaches 7 ends at 6, with Sunday added as
/// its own range when the step would have landed on 7; and to keep the
/// proto small an end equal to the start is written as 0 and a step of 1 as
/// 0. Tokeira's parse keeps every end and step and spans 1970 to 9999 for
/// any year, so measuring its calendar instead would count about 20 bytes
/// more for each one parsed: 46 bytes for `0 0 * * *` against v1.32.0's 24.
fn go_form_ranges(
    value: &str,
    default: &str,
    min: i32,
    max: i32,
    field: GoField,
) -> Vec<proto_schedule::Range> {
    let value = match value.trim() {
        "" => default,
        value => value,
    };
    if value == "*" && field == GoField::Year {
        return Vec::new();
    }
    let mut ranges = Vec::new();
    for part in value.split(',') {
        let (part, step, has_step) = match part.split_once('/') {
            Some((part, step)) => (part, step.parse::<i32>().unwrap_or(1).max(1), true),
            None => (part, 1, false),
        };
        let (start, mut end) = if part == "*" {
            (min, max)
        } else if let Some((start, end)) = part.split_once('-') {
            (
                parse_named_int(start).unwrap_or(min),
                parse_named_int(end).unwrap_or(max),
            )
        } else {
            let value = parse_named_int(part).unwrap_or(min);
            (value, if has_step { max } else { value })
        };
        if field == GoField::DayOfWeek && end == 7 {
            if (7 - start) % step == 0 && (step > 1 || start > 1) {
                ranges.push(proto_schedule::Range::default());
                if start == 7 {
                    continue;
                }
            }
            end = 6;
        }
        ranges.push(proto_schedule::Range {
            start,
            end: if start == end { 0 } else { end },
            step: if step == 1 { 0 } else { step },
        });
    }
    ranges
}

fn go_payloads_size(payloads: &common::Payloads) -> usize {
    payloads
        .payloads
        .iter()
        .map(|payload| length_delimited_size(1, go_payload_size(payload)))
        .sum()
}

/// A start action's length as Go encodes it: the fields that hold payloads
/// measured with [`go_payload_size`], every other field as prost encodes it,
/// to the same length.
fn go_new_workflow_execution_info_size(info: &workflow::NewWorkflowExecutionInfo) -> usize {
    use prost::encoding::message::encoded_len;
    let prost_payload_fields = info.input.as_ref().map_or(0, |v| encoded_len(4, v))
        + info.memo.as_ref().map_or(0, |v| encoded_len(11, v))
        + info
            .search_attributes
            .as_ref()
            .map_or(0, |v| encoded_len(12, v))
        + info.header.as_ref().map_or(0, |v| encoded_len(13, v))
        + info
            .user_metadata
            .as_ref()
            .map_or(0, |v| encoded_len(14, v));
    let go_payload_fields = info
        .input
        .as_ref()
        .map_or(0, |v| length_delimited_size(4, go_payloads_size(v)))
        + info.memo.as_ref().map_or(0, |v| {
            length_delimited_size(11, go_payload_map_size(&v.fields))
        })
        + info.search_attributes.as_ref().map_or(0, |v| {
            length_delimited_size(12, go_payload_map_size(&v.indexed_fields))
        })
        + info.header.as_ref().map_or(0, |v| {
            length_delimited_size(13, go_payload_map_size(&v.fields))
        })
        + info.user_metadata.as_ref().map_or(0, |v| {
            length_delimited_size(
                14,
                v.summary
                    .as_ref()
                    .map_or(0, |p| length_delimited_size(1, go_payload_size(p)))
                    + v.details
                        .as_ref()
                        .map_or(0, |p| length_delimited_size(2, go_payload_size(p))),
            )
        });
    prost::Message::encoded_len(info) - prost_payload_fields + go_payload_fields
}

fn go_schedule_action_size(action: &proto_schedule::ScheduleAction) -> usize {
    match action.action.as_ref() {
        Some(schedule_action::Action::StartWorkflow(start)) => {
            length_delimited_size(1, go_new_workflow_execution_info_size(start))
        }
        None => 0,
    }
}

/// The name v1.32.0 gives the initial memo entry that holds a schedule's
/// list view (`MemoFieldInfo`, `service/worker/scheduler/workflow.go:88
/// @ v1.32.0`).
const SCHEDULE_INFO_MEMO_FIELD: &str = "ScheduleInfo";

/// How many repeated spec entries of each kind v1.32.0's list view keeps
/// (`SpecFieldLengthLimit`, `service/worker/scheduler/workflow.go:217
/// @ v1.32.0`).
const LIST_SPEC_FIELD_LENGTH_LIMIT: usize = 10;

/// The memo v1.32.0 starts a new schedule's scheduler workflow with, as its
/// size is measured against the memo size limit, before the future action
/// times are counted: the request's memo with one entry,
/// [`SCHEDULE_INFO_MEMO_FIELD`], set to the schedule's list view encoded as
/// `binary/plain` bytes (`addInitialScheduleMemo`,
/// `service/frontend/workflow_handler.go:6997-7016`;
/// `GetListInfoFromStartArgs`, `getListInfo`,
/// `service/worker/scheduler/workflow.go:1196-1219, 1732-1745 @ v1.32.0`).
/// The list view holds the canonical spec without its zone data and with
/// at most ten calendars, exclusions and intervals, the action's workflow
/// type, the notes, the pause, no recent actions, and the first five future
/// action times from now, or fewer when fewer actions remain.
#[derive(Debug)]
pub(crate) struct InitialMemoSize {
    /// The memo's other entries.
    others: usize,
    /// The list view without its future action times.
    list_view: usize,
}

impl InitialMemoSize {
    pub(crate) fn of(request: &workflowservice::CreateScheduleRequest) -> Result<Self, Status> {
        let schedule = request.schedule.as_ref();
        let mut spec = go_canonical_spec(schedule.and_then(|schedule| schedule.spec.as_ref()))?;
        spec.timezone_data = Vec::new();
        spec.structured_calendar
            .truncate(LIST_SPEC_FIELD_LENGTH_LIMIT);
        spec.exclude_structured_calendar
            .truncate(LIST_SPEC_FIELD_LENGTH_LIMIT);
        spec.interval.truncate(LIST_SPEC_FIELD_LENGTH_LIMIT);
        let state = schedule.and_then(|schedule| schedule.state.as_ref());
        let list_view = proto_schedule::ScheduleListInfo {
            spec: Some(spec),
            workflow_type: start_workflow_action(schedule)
                .and_then(|start| start.workflow_type.clone()),
            notes: state.map_or_else(String::new, |state| state.notes.clone()),
            paused: state.is_some_and(|state| state.paused),
            ..Default::default()
        };
        // An entry of the request's own under the same name is replaced.
        let others = request.memo.as_ref().map_or(0, |memo| {
            go_payload_map_size(
                memo.fields
                    .iter()
                    .filter(|(key, _)| key.as_str() != SCHEDULE_INFO_MEMO_FIELD),
            )
        });
        Ok(Self {
            others,
            list_view: prost::Message::encoded_len(&list_view),
        })
    }

    /// The memo's size with `times` as the list view's future action times.
    pub(crate) fn with_times(&self, times: &[Timestamp]) -> usize {
        let list_view = self.list_view + prost::encoding::message::encoded_len_repeated(6, times);
        let payload = go_map_entry_size(1, "encoding".len(), "binary/plain".len())
            + string_field_size(2, list_view);
        self.others + go_map_entry_size(1, SCHEDULE_INFO_MEMO_FIELD.len(), payload)
    }

    /// Nominal times end in 2100 and jitter adds less than 2^32 ms
    /// (service/worker/scheduler/spec.go:301-303, 328, 403-406 @ v1.32.0).
    /// Even the last time in 2101 fits in five varint bytes of seconds.
    /// Nonzero nanoseconds are whole milliseconds and take three to five.
    pub(crate) fn at_most(&self, count: usize) -> usize {
        self.with_times(&vec![
            Timestamp {
                seconds: 1 << 34,
                nanos: 999_999_999,
            };
            count
        ])
    }
}

/// The encoded length of `Payloads` holding the one payload
/// `PreferProtoDataConverter` makes from a message of `message_len` bytes
/// named `message_type`: what `Payloads.Size()` gives v1.32.0's size checks.
fn proto_payloads_size(message_type: &str, message_len: usize) -> usize {
    let metadata = common::Payload {
        metadata: [
            ("encoding".to_owned(), b"binary/protobuf".to_vec()),
            ("messageType".to_owned(), message_type.as_bytes().to_vec()),
        ]
        .into_iter()
        .collect(),
        ..Default::default()
    };
    length_delimited_size(
        1,
        prost::Message::encoded_len(&metadata) + string_field_size(2, message_len),
    )
}

/// PatchSchedule's checks, in v1.32.0's order: a patch is present, the request
/// ID's length, the pause and unpause notes' lengths, then the size of the
/// patch encoded as a payload against the blob size limit
/// (`service/frontend/workflow_handler.go:4779-4834 @ v1.32.0`). v1.32.0 stamps
/// a trigger without a scheduled time with `now` before it measures the
/// patch, so the size counts that timestamp too.
pub fn validate_patch_schedule_request(
    request: &workflowservice::PatchScheduleRequest,
    now: OffsetDateTime,
) -> Result<(), Status> {
    let Some(patch) = request.patch.as_ref() else {
        return Err(Status::invalid_argument("Patch is not set on request."));
    };
    validate_schedule_request_id_length(&request.request_id)?;
    if patch.pause.len() > SCHEDULE_NOTES_SIZE_LIMIT
        || patch.unpause.len() > SCHEDULE_NOTES_SIZE_LIMIT
    {
        return Err(Status::invalid_argument("Schedule notes exceeds limit."));
    }
    let mut measured = patch.clone();
    if let Some(trigger) = measured.trigger_immediately.as_mut() {
        trigger
            .scheduled_time
            .get_or_insert_with(|| to_proto_timestamp(now));
    }
    let measured = proto_payloads_size(
        SCHEDULE_PATCH_MESSAGE_TYPE,
        prost::Message::encoded_len(&measured),
    );
    if blob_exceeds_limit(measured, "PatchSchedule") {
        return Err(Status::invalid_argument(BLOB_SIZE_EXCEEDS_LIMIT));
    }
    check_text("ScheduleId", &request.schedule_id).map_err(Status::invalid_argument)?;
    check_text("RequestId", &request.request_id).map_err(Status::invalid_argument)?;
    Ok(())
}

fn translated_attributes(
    admitted: Option<SearchAttributes>,
    attributes: Option<&common::SearchAttributes>,
) -> Result<SearchAttributes, Status> {
    if let Some(admitted) = admitted {
        return Ok(admitted);
    }
    attributes
        .map(search_attributes_to_domain)
        .transpose()
        .map(Option::unwrap_or_default)
        .map_err(|err| Status::invalid_argument(err.to_string()))
}

/// Translate a request without a namespace registry. The gRPC handler
/// supplies the values decoded during admission instead.
pub fn create_schedule_request_to_edge(
    request: workflowservice::CreateScheduleRequest,
    namespace_id: NamespaceId,
    now: OffsetDateTime,
) -> Result<
    (
        NamespaceId,
        domain::ScheduleId,
        domain::ScheduleEntry,
        Option<domain::SchedulePatch>,
    ),
    Status,
> {
    create_schedule_with_attributes(request, namespace_id, now, None)
}

/// Translate only after all size checks, using the values admitted for
/// this request so client type hints cannot override the registered types.
pub(crate) fn create_schedule_with_attributes(
    request: workflowservice::CreateScheduleRequest,
    namespace_id: NamespaceId,
    now: OffsetDateTime,
    attributes: Option<ScheduleAttributes>,
) -> Result<
    (
        NamespaceId,
        domain::ScheduleId,
        domain::ScheduleEntry,
        Option<domain::SchedulePatch>,
    ),
    Status,
> {
    // The handler has admitted the action against the namespace. Its
    // errors precede the schedule's own aliases, which in turn precede
    // Tokeira's storage checks (service/frontend/workflow_handler.go:3854-3871,3649-3655 @ v1.32.0).
    search_attribute_admission::check_text_fields(
        &request.namespace,
        request.search_attributes.as_ref(),
    )
    .map_err(Status::invalid_argument)?;
    check_schedule_text(
        &request.schedule_id,
        &request.request_id,
        start_workflow_action(request.schedule.as_ref()),
    )?;
    if request.schedule_id.is_empty() {
        return Err(Status::invalid_argument("schedule_id must not be empty"));
    }

    let schedule = request
        .schedule
        .ok_or_else(|| Status::invalid_argument("schedule is required"))?;
    let schedule_id = domain::ScheduleId(request.schedule_id);
    let (start, attributes) = attributes.map(|a| (a.start, a.schedule)).unzip();
    let (spec, action, policies, state) = schedule_to_domain(schedule, start)?;
    let entry = domain::ScheduleEntry {
        schedule_id: schedule_id.clone(),
        namespace_id,
        namespace: request.namespace,
        spec,
        action,
        policies,
        state,
        info: domain::ScheduleInfo::new(now),
        memo: request
            .memo
            .as_ref()
            .map(memo_to_domain)
            .unwrap_or_default(),
        search_attributes: translated_attributes(attributes, request.search_attributes.as_ref())?,
        last_completion_result: None,
        continued_failure: None,
        conflict_token: Vec::new(),
    };
    Ok((
        namespace_id,
        schedule_id,
        entry,
        request
            .initial_patch
            .map(schedule_patch_to_domain)
            .transpose()?,
    ))
}

/// Translate a request without a namespace registry. The gRPC handler
/// supplies the values decoded during admission instead.
pub fn update_schedule_request_to_edge(
    request: workflowservice::UpdateScheduleRequest,
    namespace_id: NamespaceId,
    now: OffsetDateTime,
) -> Result<
    (
        NamespaceId,
        domain::ScheduleId,
        Vec<u8>,
        domain::ScheduleEntry,
    ),
    Status,
> {
    update_schedule_with_attributes(request, namespace_id, now, None)
}

/// Translate only after all size checks, using the values admitted for
/// this request so client type hints cannot override the registered types.
pub(crate) fn update_schedule_with_attributes(
    request: workflowservice::UpdateScheduleRequest,
    namespace_id: NamespaceId,
    now: OffsetDateTime,
    attributes: Option<ScheduleAttributes>,
) -> Result<
    (
        NamespaceId,
        domain::ScheduleId,
        Vec<u8>,
        domain::ScheduleEntry,
    ),
    Status,
> {
    if request.schedule_id.is_empty() {
        return Err(Status::invalid_argument("schedule_id must not be empty"));
    }

    let schedule = request
        .schedule
        .ok_or_else(|| Status::invalid_argument("schedule is required"))?;
    let schedule_id = domain::ScheduleId(request.schedule_id);
    let (start, attributes) = attributes.map(|a| (a.start, a.schedule)).unzip();
    let (spec, action, policies, state) = schedule_to_domain(schedule, start)?;
    let entry = domain::ScheduleEntry {
        schedule_id: schedule_id.clone(),
        namespace_id,
        namespace: request.namespace,
        spec,
        action,
        policies,
        state,
        info: domain::ScheduleInfo::new(now),
        memo: Memo::default(),
        search_attributes: translated_attributes(attributes, request.search_attributes.as_ref())?,
        last_completion_result: None,
        continued_failure: None,
        conflict_token: request.conflict_token.clone(),
    };
    Ok((namespace_id, schedule_id, request.conflict_token, entry))
}

pub fn patch_schedule_request_to_edge(
    request: workflowservice::PatchScheduleRequest,
    namespace_id: NamespaceId,
) -> Result<(NamespaceId, domain::ScheduleId, domain::SchedulePatch), Status> {
    if request.schedule_id.is_empty() {
        return Err(Status::invalid_argument("schedule_id must not be empty"));
    }
    let patch = request
        .patch
        .ok_or_else(|| Status::invalid_argument("patch is required"))
        .and_then(schedule_patch_to_domain)?;
    Ok((namespace_id, domain::ScheduleId(request.schedule_id), patch))
}

// Admission removes the scheduler's private attributes. Check presence after
// encoding too, since Describe can drop nil values. Clients distinguish an
// absent message from an empty map (service/frontend/workflow_handler.go:4556-4560,
// 5235-5237,6962-6981 @ v1.32.0).
fn schedule_attributes(attributes: common::SearchAttributes) -> Option<common::SearchAttributes> {
    (!attributes.indexed_fields.is_empty()).then_some(attributes)
}

fn schedule_memo(memo: &Memo) -> common::Memo {
    let mut memo = memo_from_domain(memo);
    // Temporal overwrites a client-supplied ScheduleInfo at creation and
    // strips it on read. Tokeira stores no scheduler value under that key.
    // service/worker/scheduler/workflow.go:88 and
    // service/frontend/workflow_handler.go:3682,6984-7016 @ v1.32.0.
    memo.fields.remove("ScheduleInfo");
    memo
}

/// Workflow-backed describe uses both cleaners' return values, so each
/// message is absent when it has no public fields. The start action retains
/// its own values (service/frontend/workflow_handler.go:4417-4426,4556-4569 @ v1.32.0).
/// Only the CHASM scheduler sets the state size. Keep the workflow-backed
/// query's zero (chasm/lib/scheduler/scheduler.go:745 and
/// service/frontend/workflow_handler.go:4564-4569 @ v1.32.0).
pub fn describe_schedule_response_to_proto(
    entry: &domain::ScheduleEntry,
) -> workflowservice::DescribeScheduleResponse {
    let memo = schedule_memo(&entry.memo);
    workflowservice::DescribeScheduleResponse {
        schedule: Some(schedule_to_proto(entry)),
        info: Some(schedule_info_to_proto(&entry.info)),
        memo: (!memo.fields.is_empty()).then_some(memo),
        search_attributes: schedule_attributes(search_attributes_without_nil_from_domain(
            &entry.search_attributes,
        )),
        conflict_token: entry.conflict_token.clone(),
    }
}

/// Each entry keeps its memo even when empty and omits empty search attributes.
/// The default CHASM list path cleans the workflow memo in place and ignores
/// the cleaner's return value (common/dynamicconfig/constants.go:3159-3161,3174-3176
/// and service/frontend/workflow_handler.go:3895-3902,5117,5128-5131,5219-5237 @ v1.32.0).
pub fn list_schedules_response_to_proto(
    entries: Vec<domain::ScheduleEntry>,
    next_page_token: Option<Vec<u8>>,
) -> workflowservice::ListSchedulesResponse {
    workflowservice::ListSchedulesResponse {
        schedules: entries
            .iter()
            .map(|entry| proto_schedule::ScheduleListEntry {
                schedule_id: entry.schedule_id.0.clone(),
                memo: Some(schedule_memo(&entry.memo)),
                search_attributes: schedule_attributes(search_attributes_from_domain(
                    &entry.search_attributes,
                )),
                info: Some(proto_schedule::ScheduleListInfo {
                    state_size_bytes: 0,
                    spec: Some(schedule_spec_to_proto_without_timezone_data(&entry.spec)),
                    workflow_type: Some(common::WorkflowType {
                        name: entry.action.start_workflow.workflow_type.0.clone(),
                    }),
                    notes: entry.state.notes.clone(),
                    paused: entry.state.paused,
                    recent_actions: entry.info.recent_actions[entry
                        .info
                        .recent_actions
                        .len()
                        .saturating_sub(SCHEDULE_LIST_ACTION_COUNT)..]
                        .iter()
                        .map(schedule_action_result_to_proto)
                        .collect(),
                    future_action_times: entry
                        .info
                        .future_action_times
                        .iter()
                        .take(SCHEDULE_LIST_ACTION_COUNT)
                        .copied()
                        .map(to_proto_timestamp)
                        .collect(),
                }),
            })
            .collect(),
        next_page_token: next_page_token.unwrap_or_default(),
    }
}

pub fn matching_times_response_to_proto(
    times: Vec<OffsetDateTime>,
) -> workflowservice::ListScheduleMatchingTimesResponse {
    workflowservice::ListScheduleMatchingTimesResponse {
        start_time: times.into_iter().map(to_proto_timestamp).collect(),
    }
}

pub fn schedule_patch_to_domain(
    patch: proto_schedule::SchedulePatch,
) -> Result<domain::SchedulePatch, Status> {
    Ok(domain::SchedulePatch {
        trigger_immediately: patch
            .trigger_immediately
            .map(|trigger| domain::TriggerImmediately {
                overlap_policy: overlap_policy_to_domain(trigger.overlap_policy),
            }),
        backfill_request: patch
            .backfill_request
            .into_iter()
            .map(|backfill| {
                Ok(domain::BackfillRequest {
                    start_time: proto_timestamp_to_time(backfill.start_time.as_ref())
                        .ok_or_else(|| Status::invalid_argument("backfill start_time required"))?,
                    end_time: proto_timestamp_to_time(backfill.end_time.as_ref())
                        .ok_or_else(|| Status::invalid_argument("backfill end_time required"))?,
                    overlap_policy: overlap_policy_to_domain(backfill.overlap_policy),
                })
            })
            .collect::<Result<_, Status>>()?,
        pause: (!patch.pause.is_empty()).then_some(patch.pause),
        unpause: (!patch.unpause.is_empty()).then_some(patch.unpause),
    })
}

fn schedule_to_domain(
    schedule: proto_schedule::Schedule,
    start_attributes: Option<SearchAttributes>,
) -> Result<
    (
        domain::ScheduleSpec,
        domain::ScheduleAction,
        domain::SchedulePolicies,
        domain::ScheduleState,
    ),
    Status,
> {
    let spec = schedule
        .spec
        .ok_or_else(|| Status::invalid_argument("schedule.spec is required"))
        .and_then(schedule_spec_to_domain)?;
    let action = schedule
        .action
        .ok_or_else(|| Status::invalid_argument("schedule.action is required"))
        .and_then(|action| schedule_action_with_attributes(action, start_attributes))?;
    let policies = schedule
        .policies
        .map(schedule_policies_to_domain)
        .unwrap_or_default();
    let state = schedule
        .state
        .map(schedule_state_to_domain)
        .unwrap_or_default();
    Ok((spec, action, policies, state))
}

pub fn schedule_spec_to_domain(
    spec: proto_schedule::ScheduleSpec,
) -> Result<domain::ScheduleSpec, Status> {
    let mut structured_calendars = spec
        .structured_calendar
        .into_iter()
        .map(structured_calendar_to_domain)
        .collect::<Vec<_>>();
    for calendar in spec.calendar {
        structured_calendars.push(compile_calendar_spec(calendar)?);
    }
    for cron in spec.cron_string {
        structured_calendars.push(compile_cron_string(&cron)?);
    }
    let intervals = spec
        .interval
        .into_iter()
        .map(interval_to_domain)
        .collect::<Result<_, Status>>()?;
    #[allow(deprecated)]
    let legacy_exclude = spec.exclude_calendar;
    let exclude_calendars = spec
        .exclude_structured_calendar
        .into_iter()
        .map(structured_calendar_to_domain)
        .chain(
            legacy_exclude
                .into_iter()
                .map(compile_calendar_spec)
                .collect::<Result<Vec<_>, _>>()?,
        )
        .collect();
    Ok(domain::ScheduleSpec {
        structured_calendars,
        intervals,
        exclude_calendars,
        start_time: proto_timestamp_to_time(spec.start_time.as_ref()),
        end_time: proto_timestamp_to_time(spec.end_time.as_ref()),
        jitter: proto_duration_to_time(spec.jitter.as_ref()),
        timezone_name: spec.timezone_name,
    })
}

pub fn schedule_spec_to_proto(spec: &domain::ScheduleSpec) -> proto_schedule::ScheduleSpec {
    schedule_spec_to_proto_inner(spec, Vec::new())
}

fn schedule_spec_to_proto_without_timezone_data(
    spec: &domain::ScheduleSpec,
) -> proto_schedule::ScheduleSpec {
    let mut proto = schedule_spec_to_proto_inner(spec, Vec::new());
    proto
        .structured_calendar
        .truncate(SCHEDULE_LIST_SPEC_FIELD_LIMIT);
    proto.interval.truncate(SCHEDULE_LIST_SPEC_FIELD_LIMIT);
    proto
        .exclude_structured_calendar
        .truncate(SCHEDULE_LIST_SPEC_FIELD_LIMIT);
    proto
}

fn schedule_spec_to_proto_inner(
    spec: &domain::ScheduleSpec,
    timezone_data: Vec<u8>,
) -> proto_schedule::ScheduleSpec {
    #[allow(deprecated)]
    let spec = proto_schedule::ScheduleSpec {
        structured_calendar: spec
            .structured_calendars
            .iter()
            .map(structured_calendar_to_proto)
            .collect(),
        cron_string: Vec::new(),
        calendar: Vec::new(),
        interval: spec.intervals.iter().map(interval_to_proto).collect(),
        exclude_calendar: Vec::new(),
        exclude_structured_calendar: spec
            .exclude_calendars
            .iter()
            .map(structured_calendar_to_proto)
            .collect(),
        start_time: spec.start_time.map(to_proto_timestamp),
        end_time: spec.end_time.map(to_proto_timestamp),
        jitter: spec.jitter.map(to_proto_duration),
        timezone_name: spec.timezone_name.clone(),
        timezone_data,
    };
    spec
}

/// Translate an action outside request admission, without a namespace registry.
pub fn schedule_action_to_domain(
    action: proto_schedule::ScheduleAction,
) -> Result<domain::ScheduleAction, Status> {
    schedule_action_with_attributes(action, None)
}

fn schedule_action_with_attributes(
    action: proto_schedule::ScheduleAction,
    attributes: Option<SearchAttributes>,
) -> Result<domain::ScheduleAction, Status> {
    let Some(schedule_action::Action::StartWorkflow(start)) = action.action else {
        return Err(Status::invalid_argument(
            "schedule action must start workflow",
        ));
    };
    crate::grpc::translate::validate_start_durations(
        start.workflow_execution_timeout.as_ref(),
        start.workflow_run_timeout.as_ref(),
        start.workflow_task_timeout.as_ref(),
        None,
    )
    .map_err(|error| Status::invalid_argument(error.to_string()))?;
    if start.versioning_override.is_some() {
        return Err(Status::invalid_argument(
            "schedule action versioning_override is not supported",
        ));
    }
    let workflow_type = start
        .workflow_type
        .ok_or_else(|| Status::invalid_argument("workflow_type is required"))?;
    let task_queue = start
        .task_queue
        .ok_or_else(|| Status::invalid_argument("task_queue is required"))?;
    // Temporal reserves these queues for its per-namespace system workers and
    // rejects a user Schedule action targeting one
    // (`service/frontend/workflow_handler.go:3950`;
    // `common/primitives/task_queues.go:45-49, 57-72 @ v1.32.0`).
    if tokeira_kernel::is_internal_per_ns_task_queue(&task_queue.name) {
        return Err(Status::invalid_argument(format!(
            "cannot use internal per-namespace task queue:{}",
            task_queue.name
        )));
    }
    Ok(domain::ScheduleAction {
        start_workflow: domain::StartWorkflowAction {
            workflow_id: WorkflowId(start.workflow_id),
            workflow_type: WorkflowType(workflow_type.name),
            task_queue: TaskQueueName(task_queue.name),
            input: start
                .input
                .as_ref()
                .map(payloads_to_domain)
                .unwrap_or_default(),
            header: start.header.as_ref().map(headers_to_domain),
            workflow_execution_timeout: crate::grpc::translate::proto_duration_to_time(
                start.workflow_execution_timeout.as_ref(),
            ),
            workflow_run_timeout: crate::grpc::translate::proto_duration_to_time(
                start.workflow_run_timeout.as_ref(),
            ),
            workflow_task_timeout: crate::grpc::translate::proto_duration_to_time(
                start.workflow_task_timeout.as_ref(),
            ),
            retry_policy: start.retry_policy.as_ref().map(retry_policy_to_domain),
            memo: start.memo.as_ref().map(memo_to_domain).unwrap_or_default(),
            // Describe returns the original clears alongside the typed values.
            // They have no entry in the admitted map
            // (service/frontend/workflow_handler.go:4564-4586 @ v1.32.0).
            search_attribute_clears: start
                .search_attributes
                .iter()
                .flat_map(|attrs| &attrs.indexed_fields)
                .filter(|(_, value)| is_temporal_nil_payload(value))
                .map(|(name, value)| (name.clone(), payload_to_domain(value)))
                .collect(),
            search_attributes: translated_attributes(attributes, start.search_attributes.as_ref())?,
            user_metadata: start.user_metadata.as_ref().map(|metadata| {
                tokeira_kernel::UserMetadata {
                    summary: metadata.summary.as_ref().map(payload_to_domain),
                    details: metadata.details.as_ref().map(payload_to_domain),
                }
            }),
        },
    })
}

pub fn schedule_action_to_proto(action: &domain::ScheduleAction) -> proto_schedule::ScheduleAction {
    let start = &action.start_workflow;
    let mut attributes = search_attributes_without_nil_from_domain(&start.search_attributes);
    attributes.indexed_fields.extend(
        start
            .search_attribute_clears
            .iter()
            .map(|(name, value)| (name.clone(), payload_from_domain(value))),
    );
    proto_schedule::ScheduleAction {
        action: Some(schedule_action::Action::StartWorkflow(
            workflow::NewWorkflowExecutionInfo {
                workflow_id: start.workflow_id.0.clone(),
                workflow_type: Some(common::WorkflowType {
                    name: start.workflow_type.0.clone(),
                }),
                task_queue: Some(task_queue_from_domain(&start.task_queue)),
                input: Some(payloads_from_domain(&start.input)),
                header: start.header.as_ref().map(headers_from_domain),
                workflow_execution_timeout: start.workflow_execution_timeout.map(to_proto_duration),
                workflow_run_timeout: start.workflow_run_timeout.map(to_proto_duration),
                workflow_task_timeout: start.workflow_task_timeout.map(to_proto_duration),
                workflow_id_reuse_policy: enums::WorkflowIdReusePolicy::AllowDuplicate as i32,
                retry_policy: start.retry_policy.as_ref().map(retry_policy_from_domain),
                cron_schedule: String::new(),
                memo: Some(memo_from_domain(&start.memo)),
                search_attributes: Some(attributes),
                user_metadata: start
                    .user_metadata
                    .as_ref()
                    .map(|metadata| sdk::UserMetadata {
                        summary: metadata.summary.as_ref().map(payload_from_domain),
                        details: metadata.details.as_ref().map(payload_from_domain),
                    }),
                versioning_override: None,
                priority: None,
            },
        )),
    }
}

pub fn schedule_policies_to_domain(
    policies: proto_schedule::SchedulePolicies,
) -> domain::SchedulePolicies {
    domain::SchedulePolicies {
        overlap_policy: overlap_policy_to_domain(policies.overlap_policy),
        catchup_window: domain::resolve_catchup_window(proto_duration_to_time(
            policies.catchup_window.as_ref(),
        )),
        pause_on_failure: policies.pause_on_failure,
        keep_original_workflow_id: policies.keep_original_workflow_id,
    }
}

pub fn schedule_policies_to_proto(
    policies: &domain::SchedulePolicies,
) -> proto_schedule::SchedulePolicies {
    proto_schedule::SchedulePolicies {
        overlap_policy: overlap_policy_to_proto(policies.overlap_policy),
        catchup_window: Some(to_proto_duration(policies.catchup_window)),
        pause_on_failure: policies.pause_on_failure,
        keep_original_workflow_id: policies.keep_original_workflow_id,
    }
}

pub fn schedule_state_to_domain(state: proto_schedule::ScheduleState) -> domain::ScheduleState {
    domain::ScheduleState {
        notes: state.notes,
        paused: state.paused,
        limited_actions: state.limited_actions,
        remaining_actions: state.remaining_actions,
    }
}

pub fn schedule_state_to_proto(state: &domain::ScheduleState) -> proto_schedule::ScheduleState {
    proto_schedule::ScheduleState {
        notes: state.notes.clone(),
        paused: state.paused,
        limited_actions: state.limited_actions,
        remaining_actions: state.remaining_actions,
    }
}

pub fn schedule_info_to_proto(info: &domain::ScheduleInfo) -> proto_schedule::ScheduleInfo {
    #[allow(deprecated)]
    let info = proto_schedule::ScheduleInfo {
        state_size_bytes: 0,
        action_count: info.action_count,
        missed_catchup_window: info.missed_catchup_window,
        overlap_skipped: info.overlap_skipped,
        buffer_dropped: info.buffer_dropped,
        buffer_size: info.buffered_actions.len() as i64,
        running_workflows: info
            .running_workflows
            .iter()
            .map(workflow_execution_to_proto)
            .collect(),
        recent_actions: info
            .recent_actions
            .iter()
            .map(schedule_action_result_to_proto)
            .collect(),
        future_action_times: info
            .future_action_times
            .iter()
            .copied()
            .map(to_proto_timestamp)
            .collect(),
        create_time: Some(to_proto_timestamp(info.create_time)),
        update_time: info.update_time.map(to_proto_timestamp),
        invalid_schedule_error: String::new(),
    };
    info
}

fn schedule_to_proto(entry: &domain::ScheduleEntry) -> proto_schedule::Schedule {
    proto_schedule::Schedule {
        spec: Some(schedule_spec_to_proto(&entry.spec)),
        action: Some(schedule_action_to_proto(&entry.action)),
        policies: Some(schedule_policies_to_proto(&entry.policies)),
        state: Some(schedule_state_to_proto(&entry.state)),
    }
}

fn schedule_action_result_to_proto(
    result: &domain::ScheduleActionResult,
) -> proto_schedule::ScheduleActionResult {
    proto_schedule::ScheduleActionResult {
        schedule_time: Some(to_proto_timestamp(result.schedule_time)),
        actual_time: Some(to_proto_timestamp(result.actual_time)),
        start_workflow_result: result
            .start_workflow_result
            .as_ref()
            .map(workflow_execution_to_proto),
        start_workflow_status: workflow_status_to_proto(result.start_workflow_status),
    }
}

fn workflow_execution_to_proto(execution: &domain::WorkflowExecution) -> common::WorkflowExecution {
    common::WorkflowExecution {
        workflow_id: execution.workflow_id.0.clone(),
        run_id: execution.run_id.0.to_string(),
    }
}

fn workflow_status_to_proto(status: domain::WorkflowExecutionStatus) -> i32 {
    (match status {
        domain::WorkflowExecutionStatus::Running => enums::WorkflowExecutionStatus::Running,
        domain::WorkflowExecutionStatus::Completed => enums::WorkflowExecutionStatus::Completed,
        domain::WorkflowExecutionStatus::Failed => enums::WorkflowExecutionStatus::Failed,
        domain::WorkflowExecutionStatus::Cancelled => enums::WorkflowExecutionStatus::Canceled,
        domain::WorkflowExecutionStatus::Terminated => enums::WorkflowExecutionStatus::Terminated,
        domain::WorkflowExecutionStatus::ContinuedAsNew => {
            enums::WorkflowExecutionStatus::ContinuedAsNew
        }
        domain::WorkflowExecutionStatus::TimedOut => enums::WorkflowExecutionStatus::TimedOut,
        domain::WorkflowExecutionStatus::StartFailed => enums::WorkflowExecutionStatus::Failed,
    }) as i32
}

fn overlap_policy_to_domain(value: i32) -> domain::OverlapPolicy {
    match enums::ScheduleOverlapPolicy::try_from(value).ok() {
        Some(enums::ScheduleOverlapPolicy::BufferOne) => domain::OverlapPolicy::BufferOne,
        Some(enums::ScheduleOverlapPolicy::BufferAll) => domain::OverlapPolicy::BufferAll,
        Some(enums::ScheduleOverlapPolicy::CancelOther) => domain::OverlapPolicy::CancelOther,
        Some(enums::ScheduleOverlapPolicy::TerminateOther) => domain::OverlapPolicy::TerminateOther,
        Some(enums::ScheduleOverlapPolicy::AllowAll) => domain::OverlapPolicy::AllowAll,
        _ => domain::OverlapPolicy::Skip,
    }
}

fn overlap_policy_to_proto(value: domain::OverlapPolicy) -> i32 {
    (match value {
        domain::OverlapPolicy::Skip => enums::ScheduleOverlapPolicy::Skip,
        domain::OverlapPolicy::BufferOne => enums::ScheduleOverlapPolicy::BufferOne,
        domain::OverlapPolicy::BufferAll => enums::ScheduleOverlapPolicy::BufferAll,
        domain::OverlapPolicy::CancelOther => enums::ScheduleOverlapPolicy::CancelOther,
        domain::OverlapPolicy::TerminateOther => enums::ScheduleOverlapPolicy::TerminateOther,
        domain::OverlapPolicy::AllowAll => enums::ScheduleOverlapPolicy::AllowAll,
    }) as i32
}

fn structured_calendar_to_domain(
    spec: proto_schedule::StructuredCalendarSpec,
) -> domain::StructuredCalendarSpec {
    domain::StructuredCalendarSpec {
        second: spec.second.into_iter().map(range_to_domain).collect(),
        minute: spec.minute.into_iter().map(range_to_domain).collect(),
        hour: spec.hour.into_iter().map(range_to_domain).collect(),
        day_of_month: spec.day_of_month.into_iter().map(range_to_domain).collect(),
        month: spec.month.into_iter().map(range_to_domain).collect(),
        year: spec.year.into_iter().map(range_to_domain).collect(),
        day_of_week: spec.day_of_week.into_iter().map(range_to_domain).collect(),
        comment: spec.comment,
    }
}

fn structured_calendar_to_proto(
    spec: &domain::StructuredCalendarSpec,
) -> proto_schedule::StructuredCalendarSpec {
    proto_schedule::StructuredCalendarSpec {
        second: spec.second.iter().copied().map(range_to_proto).collect(),
        minute: spec.minute.iter().copied().map(range_to_proto).collect(),
        hour: spec.hour.iter().copied().map(range_to_proto).collect(),
        day_of_month: spec
            .day_of_month
            .iter()
            .copied()
            .map(range_to_proto)
            .collect(),
        month: spec.month.iter().copied().map(range_to_proto).collect(),
        year: spec.year.iter().copied().map(range_to_proto).collect(),
        day_of_week: spec
            .day_of_week
            .iter()
            .copied()
            .map(range_to_proto)
            .collect(),
        comment: spec.comment.clone(),
    }
}

fn range_to_domain(range: proto_schedule::Range) -> domain::Range {
    domain::Range {
        start: range.start,
        end: if range.end < range.start {
            range.start
        } else {
            range.end
        },
        step: if range.step <= 0 { 1 } else { range.step },
    }
}

fn range_to_proto(range: domain::Range) -> proto_schedule::Range {
    proto_schedule::Range {
        start: range.start,
        end: range.end,
        step: range.step,
    }
}

fn interval_to_domain(
    interval: proto_schedule::IntervalSpec,
) -> Result<domain::IntervalSpec, Status> {
    let interval_duration = proto_duration_to_time(interval.interval.as_ref())
        .ok_or_else(|| Status::invalid_argument("interval.interval is required"))?;
    if interval_duration <= Duration::ZERO {
        return Err(Status::invalid_argument("interval must be positive"));
    }
    Ok(domain::IntervalSpec {
        interval: interval_duration,
        phase: proto_duration_to_time(interval.phase.as_ref()).unwrap_or(Duration::ZERO),
    })
}

fn interval_to_proto(interval: &domain::IntervalSpec) -> proto_schedule::IntervalSpec {
    proto_schedule::IntervalSpec {
        interval: Some(to_proto_duration(interval.interval)),
        // v1.31.0's normalized V1 schedule preserves an omitted zero phase;
        // projecting an explicit `0s` breaks exact proto equality for clients.
        phase: (interval.phase != Duration::ZERO).then(|| to_proto_duration(interval.phase)),
    }
}

pub fn compile_calendar_spec(
    calendar: proto_schedule::CalendarSpec,
) -> Result<domain::StructuredCalendarSpec, Status> {
    // An empty second, minute or hour means 0, but `*` and a stepped start
    // span the field's whole range (`service/worker/scheduler/calendar.go:226-228
    // @ v1.32.0`): `minute: "*"` fires every minute, not only at minute 0.
    Ok(domain::StructuredCalendarSpec {
        second: parse_calendar_field(&calendar.second, 0, 59, true)?,
        minute: parse_calendar_field(&calendar.minute, 0, 59, true)?,
        hour: parse_calendar_field(&calendar.hour, 0, 23, true)?,
        day_of_month: parse_calendar_field(&calendar.day_of_month, 1, 31, false)?,
        month: parse_calendar_field(&calendar.month, 1, 12, false)?,
        year: parse_calendar_field(&calendar.year, 1970, 9999, false)?,
        day_of_week: parse_calendar_field(&calendar.day_of_week, 0, 6, false)?,
        comment: calendar.comment,
    })
}

fn compile_cron_string(cron: &str) -> Result<domain::StructuredCalendarSpec, Status> {
    let (expression, comment) = cron.split_once('#').unwrap_or((cron, ""));
    let fields: Vec<_> = expression.split_whitespace().collect();
    let fields = match fields.as_slice() {
        ["@hourly"] => vec!["0", "0", "*", "*", "*", "*", "*"],
        ["@daily"] => vec!["0", "0", "0", "*", "*", "*", "*"],
        ["@weekly"] => vec!["0", "0", "0", "*", "*", "0", "*"],
        ["@monthly"] => vec!["0", "0", "0", "1", "*", "*", "*"],
        ["@yearly"] | ["@annually"] => vec!["0", "0", "0", "1", "1", "*", "*"],
        [minute, hour, dom, month, dow] => {
            vec!["0", *minute, *hour, *dom, *month, *dow, "*"]
        }
        [minute, hour, dom, month, dow, year] => {
            vec!["0", *minute, *hour, *dom, *month, *dow, *year]
        }
        [second, minute, hour, dom, month, dow, year] => {
            vec![*second, *minute, *hour, *dom, *month, *dow, *year]
        }
        // service/worker/scheduler/calendar.go:273-295 @ v1.32.0
        _ => {
            return Err(Status::invalid_argument(
                "CronString does not have 5-7 fields",
            ));
        }
    };
    Ok(domain::StructuredCalendarSpec {
        second: parse_calendar_field(fields[0], 0, 59, false)?,
        minute: parse_calendar_field(fields[1], 0, 59, false)?,
        hour: parse_calendar_field(fields[2], 0, 23, false)?,
        day_of_month: parse_calendar_field(fields[3], 1, 31, false)?,
        month: parse_calendar_field(fields[4], 1, 12, false)?,
        day_of_week: parse_calendar_field(fields[5], 0, 6, false)?,
        year: parse_calendar_field(fields[6], 1970, 9999, false)?,
        // Cron text is normalized away. Only a trailing `#` comment survives
        // into StructuredCalendarSpec (`calendar.go:241-302 @ v1.31.0`).
        comment: comment.trim().to_string(),
    })
}

fn parse_calendar_field(
    value: &str,
    default_start: i32,
    default_end: i32,
    zero_default: bool,
) -> Result<Vec<domain::Range>, Status> {
    if value.is_empty() {
        return Ok(if zero_default {
            vec![domain::Range {
                start: default_start,
                end: default_start,
                step: 1,
            }]
        } else {
            vec![domain::Range {
                start: default_start,
                end: default_end,
                step: 1,
            }]
        });
    }
    if value == "*" {
        return Ok(vec![domain::Range {
            start: default_start,
            end: default_end,
            step: 1,
        }]);
    }
    value
        .split(',')
        .map(|part| {
            let (base, step, has_step) = match part.split_once('/') {
                Some((base, step)) => (base, step.parse::<i32>().unwrap_or(1).max(1), true),
                None => (part, 1, false),
            };
            let (start, end) = if base == "*" {
                (default_start, default_end)
            } else {
                match base.split_once('-') {
                    Some((start, end)) => (parse_named_int(start)?, parse_named_int(end)?),
                    None => {
                        let value = parse_named_int(base)?;
                        // `11/11` means 11 through the field maximum in steps
                        // of 11, not the singleton 11. This is the cron range
                        // expansion used by v1.31.0's calendar parser.
                        (value, if has_step { default_end } else { value })
                    }
                }
            };
            Ok(domain::Range { start, end, step })
        })
        .collect()
}

fn parse_named_int(value: &str) -> Result<i32, Status> {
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
            .map_err(|_| Status::invalid_argument("invalid calendar field")),
    }
}

fn proto_duration_to_time(value: Option<&ProtoDuration>) -> Option<Duration> {
    crate::grpc::translate::proto_duration_value(value)
}

fn proto_timestamp_to_time(value: Option<&Timestamp>) -> Option<OffsetDateTime> {
    value.and_then(|timestamp| {
        OffsetDateTime::from_unix_timestamp(timestamp.seconds)
            .ok()
            .map(|time| deadline_after(time, Duration::nanoseconds(i64::from(timestamp.nanos))))
    })
}

fn retry_policy_to_domain(value: &common::RetryPolicy) -> RetryPolicy {
    RetryPolicy {
        initial_interval: crate::grpc::translate::proto_duration_value(
            value.initial_interval.as_ref(),
        )
        .unwrap_or(Duration::ZERO),
        // Schedule create/update does not default the action. Retain zero so
        // firing can apply workflow defaults without changing the stored action
        // (service/frontend/workflow_handler.go:3812-3861,4528-4532;
        // service/worker/scheduler/activities.go:67-74 @ v1.31.0).
        backoff_coefficient: if value.backoff_coefficient >= 0.0 {
            value.backoff_coefficient
        } else {
            1.0
        },
        maximum_interval: crate::grpc::translate::proto_duration_value(
            value.maximum_interval.as_ref(),
        ),
        maximum_attempts: value.maximum_attempts.max(0) as u32,
        non_retryable_error_types: value.non_retryable_error_types.clone(),
    }
}

fn retry_policy_from_domain(value: &RetryPolicy) -> common::RetryPolicy {
    common::RetryPolicy {
        initial_interval: Some(to_proto_duration(value.initial_interval)),
        backoff_coefficient: value.backoff_coefficient,
        maximum_interval: value.maximum_interval.map(to_proto_duration),
        maximum_attempts: value.maximum_attempts as i32,
        non_retryable_error_types: value.non_retryable_error_types.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokeira_projection::{
        InMemoryVisibilityStore, SearchAttrType, VisibilityQueryService, VisibilityStore,
    };
    use tokeira_proto::taskqueue;

    #[test]
    fn describe_reports_an_update_time_only_after_an_update() {
        let created = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(5);
        let mut info = domain::ScheduleInfo::new(created);
        let proto = schedule_info_to_proto(&info);
        assert_eq!(proto.create_time, Some(to_proto_timestamp(created)));
        assert_eq!(proto.update_time, None);

        let updated = created + time::Duration::seconds(10);
        info.update_time = Some(updated);
        assert_eq!(
            schedule_info_to_proto(&info).update_time,
            Some(to_proto_timestamp(updated))
        );
    }

    #[test]
    fn a_wildcard_time_field_spans_its_whole_range() {
        let spans = |ranges: &[domain::Range]| {
            ranges
                .iter()
                .map(|range| (range.start, range.end, range.step))
                .collect::<Vec<_>>()
        };
        let compiled = compile_calendar_spec(proto_schedule::CalendarSpec {
            second: "7".to_string(),
            minute: "*".to_string(),
            hour: "*/6".to_string(),
            ..Default::default()
        })
        .expect("valid calendar");
        assert_eq!(spans(&compiled.second), [(7, 7, 1)]);
        assert_eq!(spans(&compiled.minute), [(0, 59, 1)]);
        assert_eq!(spans(&compiled.hour), [(0, 23, 6)]);

        let defaults = compile_calendar_spec(proto_schedule::CalendarSpec {
            second: "*".to_string(),
            ..Default::default()
        })
        .expect("valid calendar");
        assert_eq!(spans(&defaults.second), [(0, 59, 1)]);
        assert_eq!(spans(&defaults.minute), [(0, 0, 1)]);
        assert_eq!(spans(&defaults.hour), [(0, 0, 1)]);
        assert_eq!(spans(&defaults.day_of_month), [(1, 31, 1)]);
    }

    fn minimal_action() -> proto_schedule::ScheduleAction {
        proto_schedule::ScheduleAction {
            action: Some(schedule_action::Action::StartWorkflow(
                workflow::NewWorkflowExecutionInfo {
                    workflow_id: "wf".to_string(),
                    workflow_type: Some(common::WorkflowType {
                        name: "workflow".to_string(),
                    }),
                    task_queue: Some(taskqueue::TaskQueue {
                        name: "q".to_string(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )),
        }
    }

    /// The smallest zone data Go's reader accepts: a version 1 header, no
    /// transitions, and one time type at UTC with its abbreviation.
    fn utc_zone_data() -> Vec<u8> {
        let mut data = b"TZif".to_vec();
        data.extend([0; 16]);
        for count in [0_u32, 0, 0, 0, 1, 4] {
            data.extend(count.to_be_bytes());
        }
        data.extend([0; 6]);
        data.extend(b"UTC\0");
        data
    }

    fn minimal_schedule() -> proto_schedule::Schedule {
        proto_schedule::Schedule {
            spec: Some(proto_schedule::ScheduleSpec {
                interval: vec![proto_schedule::IntervalSpec {
                    interval: Some(ProtoDuration {
                        seconds: 60,
                        nanos: 0,
                    }),
                    phase: None,
                }],
                timezone_name: "UTC".to_string(),
                timezone_data: utc_zone_data(),
                ..Default::default()
            }),
            action: Some(minimal_action()),
            ..Default::default()
        }
    }

    // A schedule's action may not start a workflow on a queue reserved for a
    // per-namespace system worker (`service/frontend/workflow_handler.go:3950`;
    // `common/primitives/task_queues.go:45-49, 57-72 @ v1.32.0`).
    #[test]
    fn an_action_on_a_reserved_per_namespace_queue_is_refused() {
        let action_on = |queue: &str| {
            let mut action = minimal_action();
            let Some(schedule_action::Action::StartWorkflow(start)) = &mut action.action else {
                panic!("the minimal action starts a workflow");
            };
            start.task_queue = Some(taskqueue::TaskQueue {
                name: queue.to_string(),
                ..Default::default()
            });
            action
        };
        for queue in [
            "temporal-sys-per-ns-tq",
            "temporal-sys-per-ns-anything",
            "temporal-sys-worker-controller-per-ns-tq",
        ] {
            let error = schedule_action_to_domain(action_on(queue))
                .expect_err("a reserved queue is refused");
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert_eq!(
                error.message(),
                format!("cannot use internal per-namespace task queue:{queue}")
            );
        }
        for queue in ["temporal-sys-per-ns", "temporal-sys-worker-controller"] {
            schedule_action_to_domain(action_on(queue)).expect("an ordinary queue is accepted");
        }
    }

    #[test]
    fn empty_schedule_id_rejected() {
        let err = create_schedule_request_to_edge(
            workflowservice::CreateScheduleRequest {
                namespace: "default".to_string(),
                schedule_id: String::new(),
                schedule: Some(minimal_schedule()),
                ..Default::default()
            },
            tokeira_types::DEFAULT_NAMESPACE_ID,
            time::OffsetDateTime::now_utc(),
        )
        .expect_err("empty schedule id should be invalid");

        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("schedule_id"));
    }

    #[test]
    fn missing_spec_rejected() {
        let err = create_schedule_request_to_edge(
            workflowservice::CreateScheduleRequest {
                namespace: "default".to_string(),
                schedule_id: "s1".to_string(),
                schedule: Some(proto_schedule::Schedule {
                    action: Some(minimal_action()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            tokeira_types::DEFAULT_NAMESPACE_ID,
            time::OffsetDateTime::now_utc(),
        )
        .expect_err("missing spec should be invalid");

        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("schedule.spec"));
    }

    #[test]
    fn invalid_proto_returns_error() {
        let err = schedule_spec_to_domain(proto_schedule::ScheduleSpec {
            interval: vec![proto_schedule::IntervalSpec {
                interval: Some(ProtoDuration {
                    seconds: -1,
                    nanos: 0,
                }),
                phase: None,
            }],
            ..Default::default()
        })
        .expect_err("negative interval should be invalid");

        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert!(err.message().contains("interval"));
    }

    #[test]
    fn list_empty_namespace() {
        let response = list_schedules_response_to_proto(Vec::new(), None);

        assert!(response.schedules.is_empty());
        assert!(response.next_page_token.is_empty());
    }

    #[test]
    fn list_info_drops_timezone_data() {
        let (_, _, entry, _) = create_schedule_request_to_edge(
            workflowservice::CreateScheduleRequest {
                namespace: "default".to_string(),
                schedule_id: "s1".to_string(),
                schedule: Some(minimal_schedule()),
                ..Default::default()
            },
            tokeira_types::DEFAULT_NAMESPACE_ID,
            time::OffsetDateTime::now_utc(),
        )
        .expect("valid schedule");

        let response = list_schedules_response_to_proto(vec![entry], None);
        let list_spec = response.schedules[0]
            .info
            .as_ref()
            .and_then(|info| info.spec.as_ref())
            .expect("list spec");

        assert!(list_spec.timezone_data.is_empty());
        assert_eq!(list_spec.timezone_name, "UTC");
    }

    #[test]
    fn normalized_zero_interval_phase_stays_omitted() {
        let domain = schedule_spec_to_domain(proto_schedule::ScheduleSpec {
            interval: vec![proto_schedule::IntervalSpec {
                interval: Some(ProtoDuration {
                    seconds: 60,
                    nanos: 0,
                }),
                phase: None,
            }],
            ..Default::default()
        })
        .expect("valid interval");

        let projected = schedule_spec_to_proto(&domain);
        assert!(projected.interval[0].phase.is_none());
    }

    #[test]
    fn cron_step_extends_to_field_max_and_text_is_not_a_comment() {
        let calendar = compile_cron_string("11 11/11 11 11 1 2011").expect("valid cron calendar");

        assert_eq!(
            calendar.hour,
            vec![domain::Range {
                start: 11,
                end: 23,
                step: 11,
            }]
        );
        assert!(calendar.comment.is_empty());
    }

    fn start_of(
        action: &mut proto_schedule::ScheduleAction,
    ) -> &mut workflow::NewWorkflowExecutionInfo {
        let Some(schedule_action::Action::StartWorkflow(start)) = &mut action.action else {
            panic!("the minimal action starts a workflow");
        };
        start
    }

    fn create_request(schedule_id: &str) -> workflowservice::CreateScheduleRequest {
        workflowservice::CreateScheduleRequest {
            namespace: "default".to_string(),
            schedule_id: schedule_id.to_string(),
            schedule: Some(minimal_schedule()),
            request_id: "request".to_string(),
            ..Default::default()
        }
    }

    // Describe reports the catchup window in force after a create or an
    // update: an unset window takes 365 days and any set window under 10 s,
    // zero and negative ones included, rises to 10 s, as v1.32.0's default
    // scheduler resolves it on start and update
    // (`service/worker/scheduler/workflow.go:260, 411-413, 1009, 1333-1342
    // @ v1.32.0`).
    #[test]
    fn describe_reports_the_resolved_catchup_window() {
        let year = ProtoDuration {
            seconds: 365 * 24 * 60 * 60,
            nanos: 0,
        };
        let seconds = |seconds| ProtoDuration { seconds, nanos: 0 };
        let described = |entry: &domain::ScheduleEntry| {
            describe_schedule_response_to_proto(entry)
                .schedule
                .and_then(|schedule| schedule.policies)
                .and_then(|policies| policies.catchup_window)
        };
        for (requested, expected) in [
            (None, year),
            (Some(seconds(0)), seconds(10)),
            (Some(seconds(-1)), seconds(10)),
            (Some(seconds(1)), seconds(10)),
            (Some(seconds(5)), seconds(10)),
            (Some(seconds(10)), seconds(10)),
            (Some(seconds(30)), seconds(30)),
        ] {
            let mut schedule = minimal_schedule();
            if let Some(window) = requested {
                schedule.policies = Some(proto_schedule::SchedulePolicies {
                    catchup_window: Some(window),
                    ..Default::default()
                });
            }
            let mut request = create_request("catchup");
            request.schedule = Some(schedule.clone());
            let (_, _, created, _) = create_schedule_request_to_edge(
                request,
                tokeira_types::DEFAULT_NAMESPACE_ID,
                OffsetDateTime::UNIX_EPOCH,
            )
            .expect("valid schedule");
            assert_eq!(described(&created), Some(expected), "create {requested:?}");

            let (_, _, _, updated) = update_schedule_request_to_edge(
                workflowservice::UpdateScheduleRequest {
                    namespace: "default".to_string(),
                    schedule_id: "catchup".to_string(),
                    schedule: Some(schedule),
                    request_id: "update".to_string(),
                    ..Default::default()
                },
                tokeira_types::DEFAULT_NAMESPACE_ID,
                OffsetDateTime::UNIX_EPOCH,
            )
            .expect("valid update");
            assert_eq!(described(&updated), Some(expected), "update {requested:?}");
        }
    }

    // The default scheduler never fills the state size, so describe reports
    // 0 however large the schedule (`describeScheduleWorkflow`,
    // `service/frontend/workflow_handler.go:4564-4566 @ v1.32.0`).
    #[test]
    fn describe_reports_a_state_size_of_zero() {
        let (_, _, mut entry, _) = create_schedule_request_to_edge(
            create_request("sized"),
            tokeira_types::DEFAULT_NAMESPACE_ID,
            OffsetDateTime::UNIX_EPOCH,
        )
        .expect("valid schedule");
        entry.state.notes = "a long stored note".repeat(100);
        let info = describe_schedule_response_to_proto(&entry)
            .info
            .expect("info");
        assert_eq!(info.state_size_bytes, 0);
    }

    fn update_request() -> workflowservice::UpdateScheduleRequest {
        workflowservice::UpdateScheduleRequest {
            namespace: "default".to_string(),
            schedule_id: "s".to_string(),
            schedule: Some(minimal_schedule()),
            request_id: "request".to_string(),
            ..Default::default()
        }
    }

    async fn schedule_request_checks(
        create: &workflowservice::CreateScheduleRequest,
    ) -> [Result<(), Status>; 2] {
        let update = workflowservice::UpdateScheduleRequest {
            namespace: create.namespace.clone(),
            schedule_id: create.schedule_id.clone(),
            schedule: create.schedule.clone(),
            search_attributes: create.search_attributes.clone(),
            ..update_request()
        };
        let namespace = tokeira_types::DEFAULT_NAMESPACE_ID;
        let visibility = &crate::EmptyVisibilityApi;
        let mut create = create.clone();
        let on_create = async {
            let attributes =
                admit_create_schedule_request(visibility, namespace, &mut create).await?;
            create_schedule_with_attributes(
                create,
                namespace,
                OffsetDateTime::UNIX_EPOCH,
                Some(attributes),
            )
            .map(|_| ())
        }
        .await;
        let on_update = admit_update_schedule_request(visibility, namespace, &update)
            .await
            .map(|_| ());
        [on_create, on_update]
    }

    #[tokio::test]
    async fn schedule_nul_is_rejected_in_both_maps_and_the_action() {
        let attrs = common::SearchAttributes {
            indexed_fields: [(
                "Owner".into(),
                common::Payload {
                    data: br#""a\u0000b""#.to_vec(),
                    ..Default::default()
                },
            )]
            .into(),
        };
        for action in [false, true] {
            let mut create = create_request("schedule");
            create.namespace = "orders".into();
            let mut bad_alias = attrs.clone();
            bad_alias
                .indexed_fields
                .insert("tag\0".into(), Default::default());
            if action {
                start_of(create.schedule.as_mut().unwrap().action.as_mut().unwrap())
                    .search_attributes = Some(bad_alias);
            } else {
                create.search_attributes = Some(bad_alias);
            }
            // The schedule's own NUL text is Tokeira's storage check, so the
            // aliases v1.32.0 maps are refused first.
            create.schedule_id = "s\0".into();
            let workflow_id =
                &mut start_of(create.schedule.as_mut().unwrap().action.as_mut().unwrap())
                    .workflow_id;
            *workflow_id = "w\0".into();
            for result in schedule_request_checks(&create).await {
                assert_eq!(
                    result.unwrap_err().message(),
                    "Namespace orders has no mapping defined for search attribute tag\0"
                );
            }
            create.schedule_id = "schedule".into();
            start_of(create.schedule.as_mut().unwrap().action.as_mut().unwrap()).workflow_id =
                "wf".into();
            if action {
                start_of(create.schedule.as_mut().unwrap().action.as_mut().unwrap())
                    .search_attributes = Some(attrs.clone());
            } else {
                create.search_attributes = Some(attrs.clone());
            }
            for result in schedule_request_checks(&create).await {
                let error = result.unwrap_err();
                assert_eq!(error.code(), tonic::Code::InvalidArgument);
                assert!(error.message().contains("invalid value for search attribute Owner of type Keyword: value must not contain the NUL"));
            }
        }
        // Each NUL field alone also follows the aliases, on create and update.
        for (schedule_id, workflow_id, field) in [
            ("s\0", "wf", "ScheduleId"),
            ("schedule", "id\0", "WorkflowId"),
        ] {
            let mut create = create_request(schedule_id);
            create.namespace = "orders".into();
            start_of(create.schedule.as_mut().unwrap().action.as_mut().unwrap()).workflow_id =
                workflow_id.into();
            create.search_attributes = Some(common::SearchAttributes {
                indexed_fields: [("tag\0".into(), Default::default())].into(),
            });
            for result in schedule_request_checks(&create).await {
                assert_eq!(
                    result.unwrap_err().message(),
                    "Namespace orders has no mapping defined for search attribute tag\0"
                );
            }
            create.search_attributes = None;
            for result in schedule_request_checks(&create).await {
                assert_eq!(
                    result.unwrap_err().message(),
                    format!("{field} must not contain the NUL character (U+0000).")
                );
            }
        }
    }

    fn invalid_interval() -> ProtoDuration {
        ProtoDuration {
            seconds: 1,
            nanos: -1,
        }
    }

    fn without_registry(
        future: impl Future<Output = Result<ScheduleAttributes, Status>>,
    ) -> Result<(), Status> {
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let std::task::Poll::Ready(result) = std::pin::pin!(future).poll(&mut cx) else {
            panic!("the empty visibility service answers synchronously");
        };
        result.map(|_| ())
    }

    fn validate_create_schedule_request(
        request: &workflowservice::CreateScheduleRequest,
    ) -> Result<(), Status> {
        without_registry(admit_create_schedule_request(
            &tokeira_projection::EmptyVisibilityApi,
            tokeira_types::DEFAULT_NAMESPACE_ID,
            &mut request.clone(),
        ))
    }

    fn validate_update_schedule_request(
        request: &workflowservice::UpdateScheduleRequest,
    ) -> Result<(), Status> {
        without_registry(admit_update_schedule_request(
            &tokeira_projection::EmptyVisibilityApi,
            tokeira_types::DEFAULT_NAMESPACE_ID,
            request,
        ))
    }

    fn refusal(result: Result<(), Status>) -> (tonic::Code, String) {
        let status = result.expect_err("the request is refused");
        (status.code(), status.message().to_owned())
    }

    // `ValidateWorkflowID` on `WorkflowIDPrefix + ScheduleId` refuses a
    // schedule ID whose scheduler workflow ID would pass 1000 bytes
    // (`service/frontend/workflow_handler.go:3826-3832 @ v1.32.0`).
    #[test]
    fn create_refuses_a_schedule_id_whose_scheduler_workflow_id_is_too_long() {
        validate_create_schedule_request(&create_request(&"s".repeat(977)))
            .expect("a 1000-byte scheduler workflow ID is accepted");
        assert_eq!(
            refusal(validate_create_schedule_request(&create_request(
                &"s".repeat(978)
            ))),
            (
                tonic::Code::InvalidArgument,
                "WorkflowId exceeds maximum allowed length (1001/1000)".to_owned()
            )
        );
    }

    // The start action's workflow ID is checked with a start time appended
    // (`service/frontend/workflow_handler.go:3937-3939 @ v1.32.0`), on create
    // and on update alike.
    #[test]
    fn the_start_action_workflow_id_is_checked_with_a_start_time_appended() {
        for length in [979, 980] {
            let mut create = create_request("s");
            let mut update = update_request();
            for schedule in [create.schedule.as_mut(), update.schedule.as_mut()] {
                let action = schedule
                    .and_then(|schedule| schedule.action.as_mut())
                    .expect("an action");
                start_of(action).workflow_id = "w".repeat(length);
            }
            let outcomes = [
                validate_create_schedule_request(&create),
                validate_update_action(&update),
            ];
            for outcome in outcomes {
                if length == 979 {
                    outcome.expect("a 1000-byte suffixed ID is accepted");
                } else {
                    assert_eq!(
                        refusal(outcome),
                        (
                            tonic::Code::InvalidArgument,
                            "WorkflowId exceeds maximum allowed length (1001/1000)".to_owned()
                        )
                    );
                }
            }
        }
    }

    // An empty workflow ID passes: the appended start time makes the checked
    // ID non-empty, so v1.32.0 refuses neither create nor update for it.
    #[test]
    fn an_empty_start_action_workflow_id_passes_the_check() {
        let mut request = create_request("s");
        let action = request
            .schedule
            .as_mut()
            .and_then(|schedule| schedule.action.as_mut())
            .expect("an action");
        start_of(action).workflow_id.clear();
        validate_create_schedule_request(&request).expect("accepted");
    }

    #[test]
    fn the_start_action_checks_follow_the_workflow_id_in_v1_32_0_order() {
        let cases: [(fn(&mut workflow::NewWorkflowExecutionInfo), &str); 6] = [
            (
                |start| start.workflow_type = None,
                "WorkflowType is not set on request.",
            ),
            (
                |start| {
                    start.workflow_type = Some(common::WorkflowType {
                        name: "t".repeat(1001),
                    })
                },
                "WorkflowType length exceeds limit.",
            ),
            (|start| start.task_queue = None, "taskQueue is not set"),
            (
                |start| {
                    start.workflow_run_timeout = Some(ProtoDuration {
                        seconds: -1,
                        nanos: 0,
                    })
                },
                "An invalid WorkflowRunTimeoutSeconds is set on request. cause: negative duration",
            ),
            (
                |start| start.cron_schedule = "* * * * *".to_owned(),
                "Scheduled workflow must not contain CronSchedule",
            ),
            (
                |start| {
                    start.workflow_id_reuse_policy =
                        enums::WorkflowIdReusePolicy::RejectDuplicate as i32
                },
                "Scheduled workflow must not contain WorkflowIDReusePolicy",
            ),
        ];
        fn start_in(
            request: &mut workflowservice::CreateScheduleRequest,
        ) -> &mut workflow::NewWorkflowExecutionInfo {
            start_of(
                request
                    .schedule
                    .as_mut()
                    .and_then(|schedule| schedule.action.as_mut())
                    .expect("an action"),
            )
        }
        for (fault, message) in cases {
            let mut request = create_request("s");
            fault(start_in(&mut request));
            assert_eq!(
                refusal(validate_create_schedule_request(&request)),
                (tonic::Code::InvalidArgument, message.to_owned())
            );
            // The over-long workflow ID comes first.
            start_in(&mut request).workflow_id = "w".repeat(980);
            assert!(
                refusal(validate_create_schedule_request(&request))
                    .1
                    .starts_with("WorkflowId exceeds")
            );
        }
    }

    #[test]
    fn an_invalid_interval_or_phase_duration_is_refused_with_the_field_named() {
        let mut request = create_request("s");
        let spec = request
            .schedule
            .as_mut()
            .and_then(|schedule| schedule.spec.as_mut())
            .expect("a spec");
        spec.interval[0].interval = Some(invalid_interval());
        assert_eq!(
            refusal(validate_create_schedule_request(&request)),
            (
                tonic::Code::InvalidArgument,
                "Invalid schedule spec: interval is not a valid duration: proto: duration \
                 (seconds:1 nanos:-1) has seconds and nanos with different signs"
                    .to_owned()
            )
        );
        let spec = request
            .schedule
            .as_mut()
            .and_then(|schedule| schedule.spec.as_mut())
            .expect("a spec");
        spec.interval[0].interval = Some(ProtoDuration {
            seconds: 60,
            nanos: 0,
        });
        spec.interval[0].phase = Some(ProtoDuration {
            seconds: 0,
            nanos: 1_000_000_000,
        });
        assert_eq!(
            refusal(validate_create_schedule_request(&request)),
            (
                tonic::Code::InvalidArgument,
                "Invalid schedule spec: phase is not a valid duration: proto: duration \
                 (nanos:1000000000) has out-of-range nanos"
                    .to_owned()
            )
        );
    }

    fn ranges(start: i32, end: i32, step: i32) -> Vec<proto_schedule::Range> {
        vec![proto_schedule::Range { start, end, step }]
    }

    fn spec_refusal(spec: proto_schedule::ScheduleSpec) -> [Result<(), (tonic::Code, String)>; 2] {
        let mut create = create_request("s");
        let mut update = update_request();
        for schedule in [create.schedule.as_mut(), update.schedule.as_mut()] {
            schedule.expect("a schedule").spec = Some(spec.clone());
        }
        let outcome = |result: Result<(), Status>| {
            result.map_err(|status| (status.code(), status.message().to_owned()))
        };
        [
            outcome(validate_create_schedule_request(&create)),
            outcome(
                validate_update_action(&update)
                    .and_then(|()| validate_update_after_action(&update))
                    .and_then(|()| validate_update_payload(&update)),
            ),
        ]
    }

    // v1.32.0 compiles the spec on create and update and refuses a calendar
    // range outside its field, an end before its start, a negative step and a
    // comment over 200 bytes, listing every fault of the first faulty calendar
    // in field order; then an interval under a second, a negative phase and a
    // phase not under its interval (`validateStructuredCalendar`,
    // `validateInterval`, `service/worker/scheduler/spec.go:199-270`;
    // `service/frontend/workflow_handler.go:6935-6938 @ v1.32.0`).
    #[test]
    fn a_spec_out_of_range_is_refused_as_v1_32_0_refuses_it() {
        let calendar = |hour, year| proto_schedule::StructuredCalendarSpec {
            hour,
            year,
            ..Default::default()
        };
        let cases = [
            (
                proto_schedule::ScheduleSpec {
                    structured_calendar: vec![
                        calendar(ranges(1, 2, 1), Vec::new()),
                        calendar(ranges(25, 26, -1), ranges(1999, 0, 0)),
                        calendar(ranges(24, 0, 0), Vec::new()),
                    ],
                    ..Default::default()
                },
                "Invalid schedule spec: invalid calendar spec: Hour Start is not in range \
                 [0-23], Hour End is before Start or not in range [0-23], Hour has invalid \
                 Step, Year Start is not in range [2000-2100]",
            ),
            (
                proto_schedule::ScheduleSpec {
                    structured_calendar: vec![calendar(ranges(5, 3, 0), Vec::new())],
                    ..Default::default()
                },
                "Invalid schedule spec: invalid calendar spec: Hour End is before Start or not \
                 in range [0-23]",
            ),
            (
                proto_schedule::ScheduleSpec {
                    calendar: vec![proto_schedule::CalendarSpec {
                        hour: "1".to_owned(),
                        comment: "c".repeat(201),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                "Invalid schedule spec: invalid calendar spec: comment is too long",
            ),
            (
                proto_schedule::ScheduleSpec {
                    cron_string: vec![format!("TZ=UTC 0 * * * * # {}", "c".repeat(201))],
                    ..Default::default()
                },
                "Invalid schedule spec: invalid calendar spec: comment is too long",
            ),
            (
                proto_schedule::ScheduleSpec {
                    interval: vec![proto_schedule::IntervalSpec {
                        interval: Some(ProtoDuration {
                            seconds: 0,
                            nanos: 999_999_999,
                        }),
                        phase: None,
                    }],
                    ..Default::default()
                },
                "Invalid schedule spec: interval is too small",
            ),
            (
                proto_schedule::ScheduleSpec {
                    interval: vec![proto_schedule::IntervalSpec {
                        interval: Some(ProtoDuration {
                            seconds: 60,
                            nanos: 0,
                        }),
                        phase: Some(ProtoDuration {
                            seconds: -1,
                            nanos: 0,
                        }),
                    }],
                    ..Default::default()
                },
                "Invalid schedule spec: phase is negative",
            ),
            (
                proto_schedule::ScheduleSpec {
                    interval: vec![proto_schedule::IntervalSpec {
                        interval: Some(ProtoDuration {
                            seconds: 60,
                            nanos: 0,
                        }),
                        phase: Some(ProtoDuration {
                            seconds: 60,
                            nanos: 0,
                        }),
                    }],
                    ..Default::default()
                },
                "Invalid schedule spec: phase cannot be greater than Interval",
            ),
            (
                proto_schedule::ScheduleSpec {
                    structured_calendar: vec![calendar(ranges(1, 0, 0), Vec::new())],
                    interval: vec![proto_schedule::IntervalSpec {
                        interval: None,
                        phase: None,
                    }],
                    ..Default::default()
                },
                "Invalid schedule spec: interval is too small",
            ),
        ];
        for (spec, message) in cases {
            for outcome in spec_refusal(spec) {
                assert_eq!(
                    outcome,
                    Err((tonic::Code::InvalidArgument, message.to_owned()))
                );
            }
        }
    }

    // A comment of 200 bytes, an end of zero, the edges of each field and
    // exclusion calendars, which v1.32.0 does not check, all pass; a cron
    // `@every` string makes an interval and has no comment to check.
    #[test]
    fn a_spec_at_the_edges_of_its_ranges_passes() {
        let spec = proto_schedule::ScheduleSpec {
            structured_calendar: vec![proto_schedule::StructuredCalendarSpec {
                second: ranges(0, 59, 0),
                minute: ranges(59, 0, 1),
                hour: ranges(0, 23, 23),
                day_of_month: ranges(1, 31, 1),
                month: ranges(12, 0, 0),
                year: ranges(2000, 2100, 1),
                day_of_week: ranges(0, 6, 1),
                comment: "c".repeat(200),
            }],
            exclude_structured_calendar: vec![proto_schedule::StructuredCalendarSpec {
                hour: ranges(99, 0, -1),
                ..Default::default()
            }],
            interval: vec![proto_schedule::IntervalSpec {
                interval: Some(ProtoDuration {
                    seconds: 1,
                    nanos: 0,
                }),
                phase: Some(ProtoDuration {
                    seconds: 0,
                    nanos: 999_999_999,
                }),
            }],
            ..Default::default()
        };
        assert_eq!(spec_refusal(spec), [Ok(()), Ok(())]);
        assert_eq!(
            cron_comment(&format!("@every 1h # {}", "c".repeat(201))),
            None
        );
        assert_eq!(cron_comment("CRON_TZ=UTC 0 * * * * #  note "), Some("note"));
    }

    // The spec's ranges are checked after its durations on both calls; on
    // create the start action's checks come after them, and on update before
    // them (`service/frontend/workflow_handler.go:3854-3861, 4649-4662 @ v1.32.0`).
    #[test]
    fn the_range_checks_follow_the_duration_checks() {
        let mut spec = proto_schedule::ScheduleSpec {
            structured_calendar: vec![proto_schedule::StructuredCalendarSpec {
                hour: ranges(24, 0, 0),
                ..Default::default()
            }],
            interval: vec![proto_schedule::IntervalSpec {
                interval: Some(invalid_interval()),
                phase: None,
            }],
            ..Default::default()
        };
        for outcome in spec_refusal(spec.clone()) {
            assert!(
                outcome
                    .expect_err("refused")
                    .1
                    .starts_with("Invalid schedule spec: interval is not a valid duration")
            );
        }
        spec.interval.clear();
        let mut create = create_request("s");
        let mut update = update_request();
        for schedule in [create.schedule.as_mut(), update.schedule.as_mut()] {
            let schedule = schedule.expect("a schedule");
            schedule.spec = Some(spec.clone());
            start_of(schedule.action.as_mut().expect("an action")).workflow_type = None;
        }
        assert_eq!(
            refusal(validate_create_schedule_request(&create)).1,
            "Invalid schedule spec: invalid calendar spec: Hour Start is not in range [0-23]"
        );
        assert_eq!(
            refusal(
                validate_update_action(&update)
                    .and_then(|()| validate_update_after_action(&update)),
            )
            .1,
            "WorkflowType is not set on request."
        );
    }

    #[test]
    fn a_list_page_size_outside_one_to_a_thousand_is_a_thousand() {
        for (requested, expected) in [
            (i32::MIN, 1000),
            (-1, 1000),
            (0, 1000),
            (1, 1),
            (1000, 1000),
            (1001, 1000),
            (i32::MAX, 1000),
        ] {
            assert_eq!(schedule_list_page_size(requested), expected, "{requested}");
        }
    }

    #[test]
    fn a_list_entry_asks_for_five_future_times() {
        let (_, _, entry, _) = create_schedule_request_to_edge(
            create_request("every-minute"),
            tokeira_types::DEFAULT_NAMESPACE_ID,
            OffsetDateTime::UNIX_EPOCH,
        )
        .expect("valid schedule");
        assert_eq!(
            list_future_action_times(&entry, OffsetDateTime::UNIX_EPOCH).len(),
            5
        );
    }

    #[test]
    fn an_update_without_a_start_action_fails_the_size_check() {
        let mut request = update_request();
        request.schedule = None;
        assert_eq!(
            refusal(validate_update_payload(&request)),
            (
                tonic::Code::InvalidArgument,
                "Only StartWorkflow action is supported for schedules".to_owned()
            )
        );
    }

    #[test]
    fn a_patch_is_checked_in_v1_32_0_order() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let mut request = workflowservice::PatchScheduleRequest {
            namespace: "default".to_owned(),
            schedule_id: "s".to_owned(),
            request_id: "r".repeat(1001),
            ..Default::default()
        };
        assert_eq!(
            refusal(validate_patch_schedule_request(&request, now)),
            (
                tonic::Code::InvalidArgument,
                "Patch is not set on request.".to_owned()
            )
        );
        request.patch = Some(proto_schedule::SchedulePatch {
            pause: "n".repeat(1001),
            ..Default::default()
        });
        assert_eq!(
            refusal(validate_patch_schedule_request(&request, now)).1,
            "RequestId length exceeds limit."
        );
        request.request_id = "r".repeat(1000);
        assert_eq!(
            refusal(validate_patch_schedule_request(&request, now)).1,
            "Schedule notes exceeds limit."
        );
        request.patch = Some(proto_schedule::SchedulePatch {
            pause: "n".repeat(1000),
            ..Default::default()
        });
        validate_patch_schedule_request(&request, now).expect("accepted");
        request.patch = Some(proto_schedule::SchedulePatch {
            trigger_immediately: Some(proto_schedule::TriggerImmediatelyRequest::default()),
            backfill_request: vec![
                proto_schedule::BackfillRequest::default();
                crate::grpc::payload_limits::blob_size_limit_error() / 2
            ],
            ..Default::default()
        });
        assert_eq!(
            refusal(validate_patch_schedule_request(&request, now)).1,
            "Blob data size exceeds limit."
        );
    }

    fn action_result(second: i64) -> domain::ScheduleActionResult {
        let at = OffsetDateTime::UNIX_EPOCH + Duration::seconds(second);
        domain::ScheduleActionResult {
            schedule_time: at,
            actual_time: at,
            start_workflow_result: None,
            start_workflow_status: domain::WorkflowExecutionStatus::Running,
        }
    }

    /// The faults an update can carry, in the order v1.32.0 checks them.
    #[derive(Clone, Copy, Debug)]
    struct UpdateFaults {
        request_id_too_long: bool,
        no_workflow_type: bool,
        bad_action_attribute: bool,
        invalid_interval: bool,
        bad_schedule_attribute: bool,
        over_blob_limit: bool,
        memo: bool,
    }

    fn faulty_update(faults: UpdateFaults) -> workflowservice::UpdateScheduleRequest {
        let mut request = update_request();
        if faults.request_id_too_long {
            request.request_id = "r".repeat(1001);
        }
        let schedule = request.schedule.as_mut().expect("a schedule");
        if faults.invalid_interval {
            schedule.spec.as_mut().expect("a spec").interval[0].interval = Some(invalid_interval());
        }
        let start = start_of(schedule.action.as_mut().expect("an action"));
        if faults.no_workflow_type {
            start.workflow_type = None;
        }
        if faults.bad_action_attribute {
            start.search_attributes = Some(attribute("WorkflowId", b"1"));
        }
        if faults.bad_schedule_attribute {
            request.search_attributes = Some(attribute("RunId", b"1"));
        }
        if faults.over_blob_limit {
            // The input and the memo count together; the input alone is over.
            start.input = Some(common::Payloads {
                payloads: vec![common::Payload {
                    data: vec![0; crate::grpc::payload_limits::blob_size_limit_error()],
                    ..Default::default()
                }],
            });
        }
        if faults.memo {
            request.memo = Some(common::Memo::default());
        }
        request
    }

    fn first_update_refusal(faults: UpdateFaults) -> Option<(tonic::Code, &'static str)> {
        let invalid = tonic::Code::InvalidArgument;
        [
            (
                faults.request_id_too_long,
                invalid,
                "RequestId length exceeds limit.",
            ),
            (
                faults.no_workflow_type,
                invalid,
                "WorkflowType is not set on request.",
            ),
            (
                faults.bad_action_attribute,
                invalid,
                "WorkflowId attribute can't be set in SearchAttributes",
            ),
            (
                faults.invalid_interval,
                invalid,
                "Invalid schedule spec: interval",
            ),
            (
                faults.bad_schedule_attribute,
                invalid,
                "RunId attribute can't be set in SearchAttributes",
            ),
            (
                faults.over_blob_limit,
                invalid,
                "Blob data size exceeds limit.",
            ),
            (
                faults.memo,
                tonic::Code::FailedPrecondition,
                "memo updates are not supported on workflow-backed schedules",
            ),
        ]
        .into_iter()
        .find(|(present, _, _)| *present)
        .map(|(_, code, message)| (code, message))
    }

    /// The faults a create can carry, in the order v1.32.0 checks them.
    #[derive(Clone, Copy, Debug)]
    struct CreateFaults {
        schedule_id_too_long: bool,
        request_id: Option<bool>,
        invalid_interval: bool,
        workflow_id_too_long: bool,
    }

    proptest::proptest! {
        // Feature: v132-lifecycle-fidelity, Property 16: schedule list caps and validation order
        #[test]
        fn prop_schedule_list_caps_and_validation_order(
            recent in 0usize..13,
            future in 0usize..13,
            bad_action_attribute in proptest::bool::ANY,
            bad_schedule_attribute in proptest::bool::ANY,
            negative_limit in proptest::bool::ANY,
            update in (
                proptest::bool::ANY,
                proptest::bool::ANY,
                proptest::bool::ANY,
                proptest::bool::ANY,
                proptest::bool::ANY,
            ),
            create in (
                proptest::bool::ANY,
                proptest::option::of(proptest::bool::ANY),
                proptest::bool::ANY,
                proptest::bool::ANY,
            ),
        ) {
            let (_, _, mut entry, _) = create_schedule_request_to_edge(
                create_request("s"),
                tokeira_types::DEFAULT_NAMESPACE_ID,
                OffsetDateTime::UNIX_EPOCH,
            )
            .expect("valid schedule");
            entry.info.recent_actions = (0..recent as i64).map(action_result).collect();
            entry.info.future_action_times = (0..future as i64)
                .map(|second| OffsetDateTime::UNIX_EPOCH + Duration::seconds(second))
                .collect();
            let response = list_schedules_response_to_proto(vec![entry], None);
            let info = response.schedules[0].info.as_ref().expect("list info");
            let kept_recent = recent.min(5);
            proptest::prop_assert_eq!(
                info.recent_actions
                    .iter()
                    .map(|action| action.schedule_time.as_ref().map(|time| time.seconds))
                    .collect::<Vec<_>>(),
                ((recent - kept_recent) as i64..recent as i64)
                    .map(Some)
                    .collect::<Vec<_>>()
            );
            proptest::prop_assert_eq!(
                info.future_action_times
                    .iter()
                    .map(|time| time.seconds)
                    .collect::<Vec<_>>(),
                (0..future.min(5) as i64).collect::<Vec<_>>()
            );

            let faults = UpdateFaults {
                request_id_too_long: update.0,
                no_workflow_type: update.1,
                bad_action_attribute,
                bad_schedule_attribute,
                invalid_interval: update.2,
                over_blob_limit: update.3,
                memo: update.4,
            };
            let request = faulty_update(faults);
            let outcome = validate_update_schedule_request(&request);
            match first_update_refusal(faults) {
                None => proptest::prop_assert!(outcome.is_ok()),
                Some((code, message)) => {
                    let (actual_code, actual) = refusal(outcome);
                    proptest::prop_assert_eq!(actual_code, code);
                    proptest::prop_assert!(actual.starts_with(message), "{actual}");
                }
            }

            let faults = CreateFaults {
                schedule_id_too_long: create.0,
                request_id: create.1,
                invalid_interval: create.2,
                workflow_id_too_long: create.3,
            };
            let mut request = create_request(if faults.schedule_id_too_long {
                "s".repeat(978)
            } else {
                "s".to_owned()
            }.as_str());
            match faults.request_id {
                Some(true) => request.request_id.clear(),
                Some(false) => request.request_id = "r".repeat(1001),
                None => {}
            }
            let schedule = request.schedule.as_mut().expect("a schedule");
            if faults.invalid_interval {
                schedule.spec.as_mut().expect("a spec").interval[0].interval =
                    Some(invalid_interval());
            }
            if faults.workflow_id_too_long {
                start_of(schedule.action.as_mut().expect("an action")).workflow_id =
                    "w".repeat(980);
            }
            if bad_action_attribute {
                start_of(schedule.action.as_mut().unwrap()).search_attributes = Some(attribute("WorkflowId", b"1"));
            }
            if bad_schedule_attribute {
                request.search_attributes = Some(attribute("RunId", b"1"));
            }
            if negative_limit {
                schedule.state = Some(proto_schedule::ScheduleState {
                    limited_actions: true,
                    remaining_actions: -1,
                    ..Default::default()
                });
            }
            let expected = if faults.schedule_id_too_long {
                Some("WorkflowId exceeds maximum allowed length (1001/1000)")
            } else if faults.request_id == Some(true) {
                Some("RequestId is not set on request.")
            } else if faults.request_id == Some(false) {
                Some("RequestId length exceeds limit.")
            } else if faults.invalid_interval {
                Some("Invalid schedule spec: interval")
            } else if faults.workflow_id_too_long {
                Some("WorkflowId exceeds maximum allowed length (1001/1000)")
            } else if bad_action_attribute {
                Some("WorkflowId attribute can't be set in SearchAttributes")
            } else if bad_schedule_attribute {
                Some("RunId attribute can't be set in SearchAttributes")
            } else if negative_limit {
                Some("Remaining actions cannot be negative when actions are limited.")
            } else {
                None
            };
            let outcome = validate_create_schedule_request(&request);
            match expected {
                None => proptest::prop_assert!(outcome.is_ok()),
                Some(message) => {
                    let (code, actual) = refusal(outcome);
                    proptest::prop_assert_eq!(code, tonic::Code::InvalidArgument);
                    proptest::prop_assert!(actual.starts_with(message), "{actual}");
                }
            }
        }
    }

    // A zone v1.32.0 cannot load is refused with its text, after the spec's
    // ranges and intervals and, on create, before the start action
    // (`service/frontend/workflow_handler.go:3851-3861, 4649-4662`;
    // `service/worker/scheduler/spec.go:77-87, 272-286 @ v1.32.0`).
    #[test]
    fn a_zone_v1_32_0_cannot_load_is_refused_after_the_ranges() {
        let in_zone = |name: &str, data: &[u8], schedule: &mut proto_schedule::Schedule| {
            let spec = schedule.spec.as_mut().expect("a spec");
            spec.timezone_name = name.to_string();
            spec.timezone_data = data.to_vec();
        };
        let unknown = "Invalid schedule spec: unknown time zone Mars/Olympus";
        let invalid = tonic::Code::InvalidArgument;

        let mut create = create_request("zoned");
        in_zone(
            "Mars/Olympus",
            b"",
            create.schedule.as_mut().expect("a schedule"),
        );
        assert_eq!(
            refusal(validate_create_schedule_request(&create)),
            (invalid, unknown.to_owned())
        );
        start_of(
            create
                .schedule
                .as_mut()
                .and_then(|schedule| schedule.action.as_mut())
                .expect("an action"),
        )
        .workflow_type = None;
        assert_eq!(
            refusal(validate_create_schedule_request(&create)),
            (invalid, unknown.to_owned())
        );
        create
            .schedule
            .as_mut()
            .and_then(|schedule| schedule.spec.as_mut())
            .expect("a spec")
            .interval[0]
            .interval = Some(invalid_interval());
        assert!(
            refusal(validate_create_schedule_request(&create))
                .1
                .starts_with("Invalid schedule spec: interval")
        );

        let mut create = create_request("dotted");
        in_zone(
            "../zone",
            b"",
            create.schedule.as_mut().expect("a schedule"),
        );
        assert_eq!(
            refusal(validate_create_schedule_request(&create)),
            (
                invalid,
                "Invalid schedule spec: time: invalid location name".to_owned()
            )
        );
        in_zone(
            "Mars/Olympus",
            &utc_zone_data(),
            create.schedule.as_mut().expect("a schedule"),
        );
        validate_create_schedule_request(&create).expect("the zone data decides");
        in_zone(
            "Europe/London",
            b"zone data",
            create.schedule.as_mut().expect("a schedule"),
        );
        assert_eq!(
            refusal(validate_create_schedule_request(&create)),
            (
                invalid,
                "Invalid schedule spec: malformed time zone information".to_owned()
            )
        );
        in_zone(
            "Europe/London",
            b"",
            create.schedule.as_mut().expect("a schedule"),
        );
        validate_create_schedule_request(&create).expect("a known zone");

        let mut update = update_request();
        in_zone(
            "Mars/Olympus",
            b"",
            update.schedule.as_mut().expect("a schedule"),
        );
        assert_eq!(
            refusal(validate_update_schedule_request(&update)),
            (invalid, unknown.to_owned())
        );
        in_zone(
            "",
            &utc_zone_data()[..40],
            update.schedule.as_mut().expect("a schedule"),
        );
        assert_eq!(
            refusal(validate_update_schedule_request(&update)),
            (
                invalid,
                "Invalid schedule spec: malformed time zone information".to_owned()
            )
        );
        start_of(
            update
                .schedule
                .as_mut()
                .and_then(|schedule| schedule.action.as_mut())
                .expect("an action"),
        )
        .workflow_type = None;
        assert_eq!(
            refusal(validate_update_schedule_request(&update)).1,
            "WorkflowType is not set on request."
        );
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    struct InternalState {
        #[prost(string, tag = "1")]
        namespace: String,
        #[prost(string, tag = "2")]
        namespace_id: String,
        #[prost(int64, tag = "7")]
        conflict_token: i64,
        #[prost(string, tag = "8")]
        schedule_id: String,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    struct StartScheduleArgs {
        #[prost(message, optional, tag = "1")]
        schedule: Option<proto_schedule::Schedule>,
        #[prost(message, optional, tag = "3")]
        initial_patch: Option<proto_schedule::SchedulePatch>,
        #[prost(message, optional, tag = "4")]
        state: Option<InternalState>,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    struct FullUpdateRequest {
        #[prost(message, optional, tag = "1")]
        schedule: Option<proto_schedule::Schedule>,
        #[prost(int64, tag = "2")]
        conflict_token: i64,
        #[prost(message, optional, tag = "3")]
        search_attributes: Option<common::SearchAttributes>,
    }

    /// The size of `Payloads` holding `message` as v1.32.0's proto data
    /// converter encodes it, built and encoded whole.
    fn encoded_payloads_size(message_type: &str, message: &impl prost::Message) -> usize {
        prost::Message::encoded_len(&common::Payloads {
            payloads: vec![common::Payload {
                metadata: [
                    ("encoding".to_owned(), b"binary/protobuf".to_vec()),
                    ("messageType".to_owned(), message_type.as_bytes().to_vec()),
                ]
                .into_iter()
                .collect(),
                data: message.encode_to_vec(),
                ..Default::default()
            }],
        })
    }

    fn with_input_of(schedule: &mut Option<proto_schedule::Schedule>, len: usize) {
        start_of(
            schedule
                .as_mut()
                .and_then(|schedule| schedule.action.as_mut())
                .expect("an action"),
        )
        .input = Some(common::Payloads {
            payloads: vec![common::Payload {
                data: vec![7; len],
                ..Default::default()
            }],
        });
    }

    /// The largest action input whose request `size` admits, found against
    /// the limit; the next byte is over it.
    fn largest_admitted_input(size: impl Fn(usize) -> usize) -> usize {
        let limit = crate::grpc::payload_limits::blob_size_limit_error();
        let mut len = limit - size(0);
        while size(len) > limit {
            len -= 1;
        }
        while size(len + 1) <= limit {
            len += 1;
        }
        len
    }

    // v1.32.0 refuses a create whose scheduler workflow input, the schedule
    // with its state and initial patch, is over the blob size limit
    // (`service/frontend/workflow_handler.go:3666-3680`;
    // `service/history/api/create_workflow_util.go:233-245, 310-318`;
    // `common/util.go:120, 604-633 @ v1.32.0`).
    #[test]
    fn create_refuses_a_scheduler_input_over_the_blob_limit() {
        let mut request = create_request("sized");
        start_workflow_action_mut(request.schedule.as_mut())
            .expect("an action")
            .search_attributes = Some(common::SearchAttributes {
            indexed_fields: [(
                "Owner".into(),
                common::Payload {
                    data: br#""orders""#.to_vec(),
                    ..Default::default()
                },
            )]
            .into(),
        });
        request.initial_patch = Some(proto_schedule::SchedulePatch {
            pause: "held".to_string(),
            ..Default::default()
        });
        let request_with = |len| {
            let mut request = request.clone();
            with_input_of(&mut request.schedule, len);
            request
        };
        let modelled = |len| {
            let request = request_with(len);
            encoded_payloads_size(
                START_SCHEDULE_ARGS_MESSAGE_TYPE,
                &StartScheduleArgs {
                    schedule: request.schedule,
                    initial_patch: request.initial_patch,
                    state: Some(InternalState {
                        namespace: request.namespace,
                        namespace_id: "00000000-0000-0000-0000-000000000000".to_owned(),
                        conflict_token: 1,
                        schedule_id: request.schedule_id,
                    }),
                },
            )
        };
        let len = largest_admitted_input(modelled);

        validate_create_payload(&request_with(len)).expect("at the limit");
        assert_eq!(
            refusal(validate_create_payload(&request_with(len + 1))),
            (
                tonic::Code::InvalidArgument,
                "Blob data size exceeds limit.".to_owned()
            )
        );
    }

    // v1.32.0 refuses an update whose signal to the scheduler workflow, the
    // schedule with the token read as a number and the search attributes,
    // is over the blob size limit, after the memo and input check and the
    // memo refusal (`service/frontend/workflow_handler.go:4676-4698,
    // 4732-4758 @ v1.32.0`).
    #[test]
    fn update_refuses_a_scheduler_signal_over_the_blob_limit() {
        let mut request = update_request();
        request.conflict_token = 5_u64.to_be_bytes().to_vec();
        request.search_attributes = Some(common::SearchAttributes {
            indexed_fields: [(
                "CustomKeywordField".to_owned(),
                common::Payload {
                    data: b"\"value\"".to_vec(),
                    ..Default::default()
                },
            )]
            .into_iter()
            .collect(),
        });
        let request_with = |len| {
            let mut request = request.clone();
            with_input_of(&mut request.schedule, len);
            request
        };
        let modelled = |len| {
            let request = request_with(len);
            encoded_payloads_size(
                FULL_UPDATE_REQUEST_MESSAGE_TYPE,
                &FullUpdateRequest {
                    schedule: request.schedule,
                    conflict_token: 5,
                    search_attributes: request.search_attributes,
                },
            )
        };
        let len = largest_admitted_input(modelled);

        validate_update_schedule_request(&request_with(len)).expect("at the limit");
        assert_eq!(
            refusal(validate_update_schedule_request(&request_with(len + 1))),
            (
                tonic::Code::InvalidArgument,
                "Blob data size exceeds limit.".to_owned()
            )
        );
        let mut with_memo = request_with(len + 1);
        with_memo.memo = Some(common::Memo::default());
        assert_eq!(
            refusal(validate_update_schedule_request(&with_memo)).0,
            tonic::Code::FailedPrecondition
        );
    }

    // Each field as v1.32.0's `makeRange` writes it; every expected value is
    // what that function returns for the same text
    // (`service/worker/scheduler/calendar.go:409-500 @ v1.32.0`).
    #[test]
    fn calendar_fields_are_measured_as_v1_32_0_parses_them() {
        use GoField::{DayOfWeek, Plain, Year};
        for (value, default, min, max, field, expected) in [
            ("", "0", 0, 59, Plain, vec![(0, 0, 0)]),
            ("*", "0", 0, 59, Plain, vec![(0, 59, 0)]),
            ("*/15", "0", 0, 59, Plain, vec![(0, 59, 15)]),
            ("5/15", "0", 0, 59, Plain, vec![(5, 59, 15)]),
            ("1-5,10", "0", 0, 23, Plain, vec![(1, 5, 0), (10, 0, 0)]),
            ("", "*", 1, 31, Plain, vec![(1, 31, 0)]),
            ("jan-mar", "*", 1, 12, Plain, vec![(1, 3, 0)]),
            ("*", "*", 2000, 2100, Year, vec![]),
            ("2030", "*", 2000, 2100, Year, vec![(2030, 0, 0)]),
            ("2030-2040/2", "*", 2000, 2100, Year, vec![(2030, 2040, 2)]),
            ("*/5", "*", 2000, 2100, Year, vec![(2000, 2100, 5)]),
            ("", "*", 0, 7, DayOfWeek, vec![(0, 6, 0)]),
            ("1-7", "*", 0, 7, DayOfWeek, vec![(1, 6, 0)]),
            ("3-7", "*", 0, 7, DayOfWeek, vec![(0, 0, 0), (3, 6, 0)]),
            ("7", "*", 0, 7, DayOfWeek, vec![(0, 0, 0)]),
            ("3/2", "*", 0, 7, DayOfWeek, vec![(0, 0, 0), (3, 6, 2)]),
            ("1-7/2", "*", 0, 7, DayOfWeek, vec![(0, 0, 0), (1, 6, 2)]),
            ("0-7", "*", 0, 7, DayOfWeek, vec![(0, 6, 0)]),
            ("mon-fri", "*", 0, 7, DayOfWeek, vec![(1, 5, 0)]),
            ("5", "*", 0, 7, DayOfWeek, vec![(5, 0, 0)]),
        ] {
            let ranges: Vec<_> = go_form_ranges(value, default, min, max, field)
                .into_iter()
                .map(|range| (range.start, range.end, range.step))
                .collect();
            assert_eq!(ranges, expected, "{value:?}");
        }
    }

    /// `0 0 * * *` as v1.32.0's parse writes it: the second, minute and hour
    /// as one empty range each, and no year.
    fn go_daily() -> proto_schedule::StructuredCalendarSpec {
        let range = |start, end| proto_schedule::Range {
            start,
            end,
            step: 0,
        };
        proto_schedule::StructuredCalendarSpec {
            second: vec![range(0, 0)],
            minute: vec![range(0, 0)],
            hour: vec![range(0, 0)],
            day_of_month: vec![range(1, 31)],
            month: vec![range(1, 12)],
            day_of_week: vec![range(0, 6)],
            ..Default::default()
        }
    }

    #[test]
    fn a_cron_string_is_measured_as_v1_32_0_parses_it() {
        assert_eq!(prost::Message::encoded_len(&go_daily()), 22);
        assert_eq!(go_form_cron("0 0 * * *"), go_daily());
        assert_eq!(go_form_cron("@daily"), go_daily());
        let mut nightly = go_daily();
        nightly.second = vec![proto_schedule::Range {
            start: 5,
            ..Default::default()
        }];
        nightly.day_of_week = vec![proto_schedule::Range {
            start: 1,
            end: 5,
            step: 0,
        }];
        nightly.year = vec![proto_schedule::Range {
            start: 2030,
            ..Default::default()
        }];
        nightly.comment = "nightly".to_owned();
        assert_eq!(go_form_cron("5 0 0 * * mon-fri 2030 # nightly "), nightly);
    }

    // A thousand cron strings, each 24 bytes in v1.32.0's canonical spec, fit
    // with an input that brings the scheduler's input to the blob limit
    // exactly, and one byte more is refused.
    #[test]
    fn a_thousand_cron_strings_at_the_limit_are_admitted() {
        let mut request = create_request("crons");
        request
            .schedule
            .as_mut()
            .and_then(|schedule| schedule.spec.as_mut())
            .expect("a spec")
            .cron_string = vec!["0 0 * * *".to_owned(); 1000];
        let request_with = |len| {
            let mut request = request.clone();
            with_input_of(&mut request.schedule, len);
            request
        };
        let modelled = |len| {
            let mut request = request_with(len);
            let spec = request
                .schedule
                .as_mut()
                .and_then(|schedule| schedule.spec.as_mut())
                .expect("a spec");
            spec.cron_string.clear();
            spec.structured_calendar = vec![go_daily(); 1000];
            encoded_payloads_size(
                START_SCHEDULE_ARGS_MESSAGE_TYPE,
                &StartScheduleArgs {
                    schedule: request.schedule,
                    initial_patch: None,
                    state: Some(InternalState {
                        namespace: request.namespace,
                        namespace_id: "00000000-0000-0000-0000-000000000000".to_owned(),
                        conflict_token: 1,
                        schedule_id: request.schedule_id,
                    }),
                },
            )
        };
        let len = largest_admitted_input(modelled);

        validate_create_payload(&request_with(len)).expect("at the limit");
        assert_eq!(
            refusal(validate_create_payload(&request_with(len + 1))),
            (
                tonic::Code::InvalidArgument,
                "Blob data size exceeds limit.".to_owned()
            )
        );
    }

    // Go writes a map entry's key and value even when they are empty, so an
    // empty memo value, an empty header key and an empty metadata value each
    // count the 2 bytes prost leaves out (`sizeMap`,
    // `google.golang.org/protobuf/internal/impl/codec_map.go:92-112` at
    // v1.36.11).
    #[test]
    fn map_entries_are_measured_as_go_writes_them() {
        let mut request = create_request("maps");
        let start = start_of(
            request
                .schedule
                .as_mut()
                .and_then(|schedule| schedule.action.as_mut())
                .expect("an action"),
        );
        start.memo = Some(common::Memo {
            fields: [("empty".to_owned(), common::Payload::default())]
                .into_iter()
                .collect(),
        });
        start.header = Some(common::Header {
            fields: [(
                String::new(),
                common::Payload {
                    data: b"x".to_vec(),
                    ..Default::default()
                },
            )]
            .into_iter()
            .collect(),
        });
        let request_with = |len| {
            let mut request = request.clone();
            with_input_of(&mut request.schedule, len);
            start_of(
                request
                    .schedule
                    .as_mut()
                    .and_then(|schedule| schedule.action.as_mut())
                    .expect("an action"),
            )
            .input
            .as_mut()
            .expect("an input")
            .payloads[0]
                .metadata
                .insert("encoding".to_owned(), Vec::new());
            request
        };
        let modelled = |len| {
            let request = request_with(len);
            encoded_payloads_size(
                START_SCHEDULE_ARGS_MESSAGE_TYPE,
                &StartScheduleArgs {
                    schedule: request.schedule,
                    initial_patch: None,
                    state: Some(InternalState {
                        namespace: request.namespace,
                        namespace_id: "00000000-0000-0000-0000-000000000000".to_owned(),
                        conflict_token: 1,
                        schedule_id: request.schedule_id,
                    }),
                },
            ) + 3 * 2
        };
        let len = largest_admitted_input(modelled);

        validate_create_payload(&request_with(len)).expect("at the limit");
        assert_eq!(
            refusal(validate_create_payload(&request_with(len + 1))),
            (
                tonic::Code::InvalidArgument,
                "Blob data size exceeds limit.".to_owned()
            )
        );
    }

    /// The memo v1.32.0 starts the scheduler workflow with, built and encoded
    /// whole: the request's memo with the list view added.
    fn initial_memo(
        request: &workflowservice::CreateScheduleRequest,
        times: &[Timestamp],
    ) -> usize {
        let schedule = request.schedule.clone().expect("a schedule");
        let mut spec = schedule.spec.expect("a spec");
        spec.timezone_data.clear();
        let state = schedule.state.unwrap_or_default();
        let list_view = proto_schedule::ScheduleListInfo {
            spec: Some(spec),
            workflow_type: start_workflow_action(request.schedule.as_ref())
                .and_then(|start| start.workflow_type.clone()),
            notes: state.notes,
            paused: state.paused,
            future_action_times: times.to_vec(),
            ..Default::default()
        };
        let mut memo = request.memo.clone().unwrap_or_default();
        memo.fields.insert(
            "ScheduleInfo".to_owned(),
            common::Payload {
                metadata: [("encoding".to_owned(), b"binary/plain".to_vec())]
                    .into_iter()
                    .collect(),
                data: prost::Message::encode_to_vec(&list_view),
                ..Default::default()
            },
        );
        prost::Message::encoded_len(&memo)
    }

    // v1.32.0 checks the scheduler workflow's memo, the request's memo with
    // the schedule's list view and its next five times, against the memo
    // size limit after the input (`service/frontend/workflow_handler.go:
    // 3681-3682, 6997-7016`; `service/history/api/create_workflow_util.go:
    // 247-260 @ v1.32.0`). A memo at the limit is admitted and one byte more
    // is refused, as is a memo over the limit before the list view's times
    // are counted. A user entry named `ScheduleInfo` is replaced.
    #[tokio::test]
    async fn create_refuses_a_memo_over_the_limit_with_its_list_view() {
        let now = time::macros::datetime!(2026-12-17 09:00:30 UTC);
        let times: Vec<_> = (1..=5)
            .map(|minute| to_proto_timestamp(now + Duration::seconds(30 + 60 * (minute - 1))))
            .collect();
        let mut request = create_request("memo");
        if let Some(state) = request.schedule.as_mut().map(|schedule| {
            schedule
                .state
                .get_or_insert_with(proto_schedule::ScheduleState::default)
        }) {
            state.notes = "noted".to_owned();
        }
        let request_with = |len| {
            let mut request = request.clone();
            request.memo = Some(common::Memo {
                fields: [
                    (
                        "user".to_owned(),
                        common::Payload {
                            data: vec![7; len],
                            ..Default::default()
                        },
                    ),
                    // Replaced by the list view.
                    ("ScheduleInfo".to_owned(), common::Payload::default()),
                ]
                .into_iter()
                .collect(),
            });
            request
        };
        let limit = crate::grpc::payload_limits::memo_size_limit_error();
        let modelled = |len| initial_memo(&request_with(len), &times);
        let mut len = limit - modelled(0);
        while modelled(len) > limit {
            len -= 1;
        }
        while modelled(len + 1) <= limit {
            len += 1;
        }
        let store = domain::ScheduleStore::new();
        let check = |request: workflowservice::CreateScheduleRequest| {
            let store = &store;
            async move {
                validate_create_schedule_request(&request)?;
                let measure = InitialMemoSize::of(&request)?;
                let (_, _, entry, _) = create_schedule_request_to_edge(
                    request,
                    tokeira_types::DEFAULT_NAMESPACE_ID,
                    now,
                )?;
                validate_create_schedule_memo(store, &measure, &entry, now).await
            }
        };

        check(request_with(len)).await.expect("at the limit");
        let refused = (
            tonic::Code::InvalidArgument,
            "Memo size exceeds limit.".to_owned(),
        );
        assert_eq!(refusal(check(request_with(len + 1)).await), refused);
        assert_eq!(refusal(check(request_with(limit)).await), refused);
    }

    // The search attributes are checked before either size: create resolves
    // them as it builds the scheduler workflow's start, before history checks
    // its input, and update before it checks the memo and input
    // (`service/frontend/workflow_handler.go:3641-3655, 4664-4681
    // @ v1.32.0`).
    #[tokio::test]
    async fn search_attributes_are_checked_before_the_sizes() {
        let limit = crate::grpc::payload_limits::blob_size_limit_error();
        let refused = (
            tonic::Code::InvalidArgument,
            "TemporalWorkerDeployment attribute can't be set in SearchAttributes".to_owned(),
        );
        let attributes = Some(common::SearchAttributes {
            indexed_fields: [(
                "TemporalWorkerDeployment".to_owned(),
                common::Payload {
                    metadata: [("encoding".to_owned(), b"json/plain".to_vec())]
                        .into_iter()
                        .collect(),
                    data: b"\"deployment\"".to_vec(),
                    ..Default::default()
                },
            )]
            .into_iter()
            .collect(),
        });

        let mut create = create_request("ordered");
        with_input_of(&mut create.schedule, limit);
        for result in schedule_request_checks(&create).await {
            assert_eq!(refusal(result).1, "Blob data size exceeds limit.");
        }
        create.search_attributes = attributes;
        for result in schedule_request_checks(&create).await {
            assert_eq!(refusal(result), refused);
        }
    }

    fn attribute(name: &str, data: &[u8]) -> common::SearchAttributes {
        common::SearchAttributes {
            indexed_fields: [(
                name.into(),
                common::Payload {
                    metadata: [("encoding".into(), b"json/plain".to_vec())].into(),
                    data: data.to_vec(),
                    ..Default::default()
                },
            )]
            .into(),
        }
    }

    #[test]
    fn schedule_attribute_value_limits_precede_the_action_count_and_blob_checks() {
        let mut create = create_request("ordered");
        let mut update = update_request();
        let limit = crate::grpc::payload_limits::blob_size_limit_error();
        with_input_of(&mut create.schedule, limit);
        with_input_of(&mut update.schedule, limit);
        create.schedule.as_mut().unwrap().state = Some(proto_schedule::ScheduleState {
            limited_actions: true,
            remaining_actions: -1,
            ..Default::default()
        });
        let value = |size: usize| {
            Some(attribute(
                "TemporalScheduledById",
                format!("\"{}\"", "x".repeat(size - 2)).as_bytes(),
            ))
        };
        create.search_attributes = value(2049);
        update.search_attributes = value(2049);
        for result in [
            validate_create_schedule_request(&create),
            validate_update_schedule_request(&update),
        ] {
            assert_eq!(refusal(result), (tonic::Code::InvalidArgument, "search attribute TemporalScheduledById value size 2049 exceeds size limit 2048".into()));
        }
        create.search_attributes = value(2048);
        assert_eq!(
            refusal(validate_create_schedule_request(&create)).1,
            "Remaining actions cannot be negative when actions are limited."
        );
        update.search_attributes = value(2048);
        assert_eq!(
            refusal(validate_update_schedule_request(&update)).1,
            BLOB_SIZE_EXCEEDS_LIMIT
        );
    }

    #[test]
    fn the_search_attribute_total_counts_the_division_and_empty_metadata_as_go_does() {
        let attributes = |size: usize| {
            let mut attrs = attribute("TemporalScheduledById", br#""s""#);
            let payload = attrs
                .indexed_fields
                .get_mut("TemporalScheduledById")
                .unwrap();
            payload.metadata.insert("empty".into(), vec![]);
            payload.metadata.insert("padding".into(), vec![0; 40_000]);
            // Go writes the empty bytes field that prost omits. Both sizes
            // here stay within the same length-prefix widths.
            let overhead = prost::Message::encoded_len(&attrs) + 2 - 40_000;
            attrs
                .indexed_fields
                .get_mut("TemporalScheduledById")
                .unwrap()
                .metadata
                .get_mut("padding")
                .unwrap()
                .resize(size - overhead, 0);
            attrs
        };
        for total in [40_960, 40_961] {
            // The division's 25-byte key and 45-byte JSON payload take
            // 76 bytes with the three tags and three length prefixes.
            let mut create = create_request("total");
            create.search_attributes = Some(attributes(total - 76));
            let mut update = update_request();
            update.search_attributes = Some(attributes(total));
            for result in [
                validate_create_schedule_request(&create),
                validate_update_schedule_request(&update),
            ] {
                if total == 40_960 {
                    result.unwrap();
                } else {
                    assert_eq!(
                        refusal(result),
                        (
                            tonic::Code::InvalidArgument,
                            "total size of search attributes 40961 exceeds size limit 40960".into()
                        )
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn action_and_schedule_attributes_use_the_namespace_types_in_frontend_order() {
        let namespace = tokeira_types::DEFAULT_NAMESPACE_ID;
        let store = InMemoryVisibilityStore::default();
        store
            .register_attr(namespace, "CustomInt".into(), SearchAttrType::Int)
            .await
            .unwrap();
        let visibility = VisibilityQueryService::new(store);
        let mut create = create_request("registry");
        let mut update = update_request();
        for schedule in [&mut create.schedule, &mut update.schedule] {
            let schedule = schedule.as_mut().unwrap();
            schedule.spec.as_mut().unwrap().interval[0].interval = Some(invalid_interval());
            start_of(schedule.action.as_mut().unwrap()).search_attributes =
                Some(attribute("CustomInt", b"true"));
        }
        let create_error = admit_create_schedule_request(&visibility, namespace, &mut create)
            .await
            .unwrap_err();
        assert!(create_error.message().contains("interval"));
        let update_error = admit_update_schedule_request(&visibility, namespace, &update)
            .await
            .unwrap_err();
        assert_eq!(update_error.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            update_error.message(),
            "invalid value for search attribute CustomInt of type Int: true"
        );

        create.schedule.as_mut().unwrap().spec = minimal_schedule().spec;
        assert_eq!(
            admit_create_schedule_request(&visibility, namespace, &mut create)
                .await
                .unwrap_err()
                .message(),
            update_error.message()
        );
        let start = start_of(create.schedule.as_mut().unwrap().action.as_mut().unwrap());
        start.search_attributes = Some(attribute("CustomInt", b"[7]"));
        create.search_attributes = Some(attribute("Unknown", b"true"));
        assert_eq!(
            admit_create_schedule_request(&visibility, namespace, &mut create)
                .await
                .unwrap_err()
                .message(),
            "Namespace default has no mapping defined for search attribute Unknown"
        );
        let mut typed = attribute("CustomInt", b"[8]");
        typed
            .indexed_fields
            .get_mut("CustomInt")
            .unwrap()
            .metadata
            .insert("type".into(), b"Keyword".to_vec());
        create.search_attributes = Some(typed);
        let admitted = admit_create_schedule_request(&visibility, namespace, &mut create)
            .await
            .unwrap();
        assert_eq!(
            admitted.start.0["CustomInt"],
            tokeira_types::SearchAttrValue::Int(7)
        );
        assert_eq!(
            admitted.schedule.0["CustomInt"],
            tokeira_types::SearchAttrValue::Int(8)
        );
    }
}
