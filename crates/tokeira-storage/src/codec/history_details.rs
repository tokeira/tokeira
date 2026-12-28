//! What an event holds that its 0.9.1 form can't.
//!
//! While a fleet is upgraded, a worker can poll through a 0.9.1 node for a run
//! that has moved to this release, and that node reads the run's history. One
//! event that it can't read makes the poll fail, and the workflow stands still.
//! So an event is stored in 0.9.1's layout, with nothing in it that 0.9.1
//! doesn't have, and an [`EventDetail`] behind the batch holds each thing that
//! this leaves out. 0.9.1 doesn't look there.
//!
//! [`split`] decides both for one kind of event, and [`restore_kind`] puts them
//! together again. It refuses a detail that [`split`] can't have made for the
//! event beside it, because there is no telling which half is right.
//!
//! # A new kind of event, or a new field
//!
//! [`split`] names every kind, so a new one doesn't compile until its author has
//! said what an older release reads in its place: a kind that the older one has,
//! with which its clients do the same. A new field is left out of the frozen
//! layout (`history_v2`) and gets a detail. After a release, the enum
//! [`EventDetail`] is closed, since that release refuses a variant that it
//! doesn't know. What comes later needs a section of its own, which it skips.

use std::{
    borrow::Cow,
    collections::HashSet,
    mem::{discriminant, replace},
};

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use tokeira_kernel::{
    AdmittedUpdateRequest, EventGroupMarker, FieldChange, HistoryEvent, HistoryEventKind,
    UpdateAdmittedOrigin, UpdateEventOutcome, UserMetadata, VersionTarget, VersioningOverride,
    WorkerVersionStamp, WorkflowTaskFailedCause, WorkflowUpdateOptionsUpdate,
};
use tokeira_types::{BuildId, Headers, Payloads};

use super::{
    decode_exact,
    history_v2::{self, EventRef},
    text_metadata::{self, ExactMetadata},
};

type Checked<T = ()> = std::result::Result<T, &'static str>;

/// The cause that 0.9.1 itself records for every number it doesn't name
/// (`wft_failed_cause_from_proto`, `crates/tokeira-edge/src/grpc/translate.rs
/// @ v0.9.1`).
const OLDER_CAUSE: WorkflowTaskFailedCause =
    WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure;

/// The last kind that 0.9.1 has, by its stored number. Tags 65 to 68 stand in
/// batches that a development build wrote.
#[cfg(debug_assertions)]
const LAST_OLDER_KIND: u32 = 64;

/// One thing that an event of 0.9.1 can't hold. The order of the variants and of
/// their fields is stored.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) enum EventDetail {
    GroupMarkers(Vec<EventGroupMarker>),
    /// The summary and the details of a command.
    UserMetadata(UserMetadata),
    /// Payload metadata that isn't text, by its place in the bytes of the event.
    ExactMetadata(ExactMetadata),
    /// What the start of a run gained.
    Start {
        inherited_build_id: Option<BuildId>,
        source_version_stamp: Option<WorkerVersionStamp>,
        /// `Some` for `WorkflowExecutionStartedV3`, which can also be without a
        /// time.
        expiration: Option<Option<OffsetDateTime>>,
    },
    /// The versioning of a start, or of the next run of a continue-as-new.
    Versioning {
        versioning_override: Option<VersioningOverride>,
        last_notified_revision: i64,
        declined_revision: i64,
    },
    WorkflowTaskStart {
        target_revision_number: i64,
        worker_version: Option<WorkerVersionStamp>,
        build_id_redirect_counter: i64,
    },
    ScheduledOnRunBuild,
    ActivityStart {
        worker_version: WorkerVersionStamp,
        build_id_redirect_counter: i64,
    },
    /// A child or the next run inherits the build of this one.
    InheritBuildId,
    ChildOverride(VersioningOverride),
    /// A request to signal or to cancel another workflow. The reason is `Some`
    /// for the kind that has one, which can also be empty.
    External {
        child_workflow_only: bool,
        reason: Option<String>,
    },
    /// A cancelled Nexus operation, where 0.9.1 reads one that **failed**. That
    /// is on purpose: its own cancelled event has no room for the failure, and
    /// it would answer with a fixed text. The SDKs turn either kind's failure
    /// into the error that workflow code gets, so a replay through an old node
    /// sees the same error as the first run.
    NexusCanceled,
    /// `None` for an event without the request.
    UpdateAccepted(Option<RequestDetail>),
    UpdateAdmitted(RequestDetail, UpdateAdmittedOrigin),
    UpdateCompleted {
        identity: String,
    },
    EmptyOutcome,
    UpdateCallbacks(Vec<WorkflowUpdateOptionsUpdate>),
    /// The override that an options event sets.
    OptionsOverride(VersioningOverride),
    ReportedCause(i32),
}

/// An update's request without its arguments. They stay in the event that 0.9.1
/// reads, and nowhere else: stored twice, a large input could take the batch
/// over its limit.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct RequestDetail {
    /// Only where it isn't the one that the event itself names.
    update_id: Option<String>,
    /// The same for the name.
    update_name: Option<String>,
    identity: String,
    header: Option<Headers>,
    /// An absent list of arguments and an empty one are different requests.
    has_input: bool,
    request_id: String,
    completion_callbacks: Vec<Vec<u8>>,
    links: Vec<Vec<u8>>,
}

impl RequestDetail {
    /// `event_id` and `event_name` are what the event itself says of the update.
    fn of(request: &AdmittedUpdateRequest, event_id: &str, event_name: &str) -> Self {
        let AdmittedUpdateRequest {
            update_id,
            identity,
            update_name,
            header,
            input,
            request_id,
            completion_callbacks,
            links,
        } = request;
        Self {
            update_id: (update_id != event_id).then(|| update_id.clone()),
            update_name: (update_name != event_name).then(|| update_name.clone()),
            identity: identity.clone(),
            header: header.clone(),
            has_input: input.is_some(),
            request_id: request_id.clone(),
            completion_callbacks: completion_callbacks.clone(),
            links: links.clone(),
        }
    }

    /// `input` is what the event itself holds for the arguments.
    fn request(
        self,
        event_id: &str,
        event_name: &str,
        input: Payloads,
    ) -> Checked<AdmittedUpdateRequest> {
        if self.update_id.as_deref() == Some(event_id)
            || self.update_name.as_deref() == Some(event_name)
        {
            return Err("update request that repeats its event");
        }
        if !self.has_input && !input.0.is_empty() {
            return Err("arguments of an update request without any");
        }
        Ok(AdmittedUpdateRequest {
            update_id: self.update_id.unwrap_or_else(|| event_id.to_owned()),
            identity: self.identity,
            update_name: self.update_name.unwrap_or_else(|| event_name.to_owned()),
            header: self.header,
            input: self.has_input.then_some(input),
            request_id: self.request_id,
            completion_callbacks: self.completion_callbacks,
            links: self.links,
        })
    }
}

/// Write the event behind `bytes` as 0.9.1 reads it, and return the rest.
pub(super) fn append(
    bytes: Vec<u8>,
    event: &HistoryEvent,
) -> postcard::Result<(Vec<u8>, Vec<EventDetail>)> {
    #[cfg(debug_assertions)]
    let start = bytes.len();
    let (older, details) = split_event(event);
    let (bytes, exact) = text_metadata::append(bytes, &EventRef::new(event, &older))?;
    #[cfg(debug_assertions)]
    {
        let ((_, _, kind), _) =
            postcard::take_from_bytes::<(i64, OffsetDateTime, u32)>(&bytes[start..])?;
        assert!(
            kind <= LAST_OLDER_KIND,
            "event kind {kind} for the previous release"
        );
    }
    Ok((bytes, with_exact_metadata(details, exact)))
}

/// The length of what [`append`] writes, and the same rest.
pub(super) fn measure(event: &HistoryEvent) -> postcard::Result<(usize, Vec<EventDetail>)> {
    let (older, details) = split_event(event);
    let (len, exact) = text_metadata::measure(&EventRef::new(event, &older))?;
    Ok((len, with_exact_metadata(details, exact)))
}

fn split_event(event: &HistoryEvent) -> (Cow<'_, HistoryEventKind>, Vec<EventDetail>) {
    let HistoryEvent {
        event_id: _,
        happened_at: _,
        kind,
        event_group_markers,
        user_metadata,
    } = event;
    let (older, mut details) = split(kind);
    if !event_group_markers.is_empty() {
        details.push(EventDetail::GroupMarkers(event_group_markers.clone()));
    }
    if let Some(metadata) = user_metadata {
        details.push(EventDetail::UserMetadata(metadata.clone()));
    }
    (older, details)
}

fn with_exact_metadata(mut details: Vec<EventDetail>, exact: ExactMetadata) -> Vec<EventDetail> {
    if !exact.is_empty() {
        details.push(EventDetail::ExactMetadata(exact));
    }
    details
}

/// Put the details of a batch back into its events. `stored` has the bytes of
/// each event.
///
/// After an error the caller must discard the events.
pub(super) fn restore(events: &mut [HistoryEvent], stored: &[&[u8]], payload: &[u8]) -> Checked {
    let entries =
        decode_exact::<Vec<(u32, Vec<EventDetail>)>>(payload).ok_or("undecodable event details")?;
    if entries.is_empty() || !entries.windows(2).all(|pair| pair[0].0 < pair[1].0) {
        return Err("empty, unordered or duplicate event details");
    }
    for (place, details) in entries {
        let place = usize::try_from(place).map_err(|_| "event details without their event")?;
        let (event, stored) = events
            .get_mut(place)
            .zip(stored.get(place))
            .ok_or("event details without their event")?;
        restore_event(event, stored, details)?;
    }
    Ok(())
}

fn restore_event(event: &mut HistoryEvent, stored: &[u8], details: Vec<EventDetail>) -> Checked {
    check_list(&details)?;
    // The exact bytes go into the stored event, so they come before anything
    // that changes the decoded one.
    if let Some(exact) = details.iter().find_map(|detail| match detail {
        EventDetail::ExactMetadata(exact) => Some(exact),
        _ => None,
    }) {
        let exact = text_metadata::restore(stored, exact)?;
        *event = decode_exact::<history_v2::Event>(&exact)
            .ok_or("undecodable event with its exact metadata")?
            .into();
    }
    for detail in details {
        match detail {
            EventDetail::ExactMetadata(_) => {}
            EventDetail::GroupMarkers(markers) => {
                if markers.is_empty() {
                    return Err("empty list of event group markers");
                }
                event.event_group_markers = markers;
            }
            EventDetail::UserMetadata(metadata) => event.user_metadata = Some(metadata),
            detail => restore_kind(&mut event.kind, detail)?,
        }
    }
    Ok(())
}

/// An event has details only if it needs some, and each at most once.
pub(super) fn check_list(details: &[EventDetail]) -> Checked {
    let mut variants = HashSet::new();
    if details.is_empty()
        || !details
            .iter()
            .all(|detail| variants.insert(discriminant(detail)))
    {
        return Err("empty or repeated details of an event");
    }
    Ok(())
}

/// What 0.9.1 reads in place of an override that it doesn't have, or `None` for
/// one that it has.
///
/// It is the version that the override names, whatever a state holds in its place
/// (`older_view`): 0.9.1 routes by a state, and never by the history of a run
/// that has moved to this release.
fn older_override(exact: &VersioningOverride) -> Option<VersioningOverride> {
    match exact {
        VersioningOverride::Pinned { .. } | VersioningOverride::AutoUpgrade => None,
        VersioningOverride::OneTime { target: version }
        | VersioningOverride::PinnedUnrecognised { version, .. } => {
            Some(VersioningOverride::Pinned {
                version: version.clone(),
            })
        }
    }
}

/// What 0.9.1 reads where callbacks were attached to updates. It records nothing
/// itself in that case, so this changes nothing.
fn unchanged_options() -> HistoryEventKind {
    HistoryEventKind::WorkflowExecutionOptionsUpdated {
        identity: String::new(),
        versioning_override: FieldChange::Unchanged,
        completion_callbacks: FieldChange::Unchanged,
        attached_completion_callbacks: Vec::new(),
        attached_links: Vec::new(),
        attached_request_id: None,
        priority: FieldChange::Unchanged,
    }
}

/// The versioning information in an event, borrowed as the event is.
macro_rules! versioning_info {
    ($kind:expr) => {
        match $kind {
            HistoryEventKind::WorkflowExecutionStarted {
                versioning_info, ..
            }
            | HistoryEventKind::WorkflowExecutionStartedV2 {
                versioning_info, ..
            }
            | HistoryEventKind::WorkflowExecutionStartedV3 {
                versioning_info, ..
            }
            | HistoryEventKind::WorkflowExecutionContinuedAsNew {
                successor_versioning_info: versioning_info,
                ..
            } => Some(versioning_info),
            _ => None,
        }
    };
}

/// Whether the event holds a move of its run to no version. The frozen layout
/// has named targets only, and no detail for another, because a move never
/// passes to the next run.
pub(super) fn holds_unversioned_move(event: &HistoryEvent) -> bool {
    let info = versioning_info!(&event.kind);
    info.and_then(Option::as_ref)
        .is_some_and(|info| info.version_transition == Some(VersionTarget::Unversioned))
}

macro_rules! start_kinds {
    ($($field:ident)*) => {
        /// The older start with everything that it has a place for.
        fn start_without_expiration(exact: &HistoryEventKind) -> Option<HistoryEventKind> {
            let HistoryEventKind::WorkflowExecutionStartedV3 {
                $($field,)*
                workflow_execution_expiration_time: _,
            } = exact
            else {
                return None;
            };
            Some(HistoryEventKind::WorkflowExecutionStartedV2 {
                $($field: $field.clone(),)*
            })
        }

        fn start_with_expiration(
            older: HistoryEventKind,
            workflow_execution_expiration_time: Option<OffsetDateTime>,
        ) -> Checked<HistoryEventKind> {
            let HistoryEventKind::WorkflowExecutionStartedV2 { $($field,)* } = older else {
                return Err(MISFIT);
            };
            Ok(HistoryEventKind::WorkflowExecutionStartedV3 {
                $($field,)*
                workflow_execution_expiration_time,
            })
        }
    };
}

start_kinds! {
    inherited_build_id source_version_stamp workflow_type task_queue input header memo
    search_attributes request_id identity continued_execution_run_id first_execution_run_id
    retry_policy initiator attempt workflow_execution_timeout workflow_run_timeout
    workflow_task_timeout parent_workflow_id parent_run_id parent_namespace_id
    parent_namespace_name parent_initiated_event_id root_workflow_id root_run_id
    original_execution_run_id continued_failure last_completion_result cron_schedule
    workflow_start_delay completion_callbacks user_metadata links priority versioning_info
    worker_deployment_name eager_execution_accepted
}

/// What 0.9.1 reads of an event's kind, and the details that hold the rest.
///
/// A field that 0.9.1 doesn't have needs no other event, because the frozen
/// layout leaves it out. So most events stay borrowed. One is copied only where
/// 0.9.1 reads another kind or another value.
///
/// The answers are part of the stored format: [`restore_kind`] refuses a detail
/// beside any other event.
pub(super) fn split(exact: &HistoryEventKind) -> (Cow<'_, HistoryEventKind>, Vec<EventDetail>) {
    use HistoryEventKind as K;

    let mut older = Cow::Borrowed(exact);
    let mut details = Vec::new();
    match exact {
        K::WorkflowExecutionStarted { .. } => split_versioning(&mut older, &mut details),
        K::WorkflowExecutionStartedV2 {
            inherited_build_id,
            source_version_stamp,
            ..
        } => {
            if inherited_build_id.is_some() || source_version_stamp.is_some() {
                details.push(EventDetail::Start {
                    inherited_build_id: inherited_build_id.clone(),
                    source_version_stamp: source_version_stamp.clone(),
                    expiration: None,
                });
            }
            split_versioning(&mut older, &mut details);
        }
        K::WorkflowExecutionStartedV3 {
            inherited_build_id,
            source_version_stamp,
            workflow_execution_expiration_time,
            ..
        } => {
            details.push(EventDetail::Start {
                inherited_build_id: inherited_build_id.clone(),
                source_version_stamp: source_version_stamp.clone(),
                expiration: Some(*workflow_execution_expiration_time),
            });
            older = Cow::Owned(start_without_expiration(exact).expect("the kind that was matched"));
            split_versioning(&mut older, &mut details);
        }
        K::WorkflowExecutionContinuedAsNew {
            inherit_build_id, ..
        } => {
            if *inherit_build_id {
                details.push(EventDetail::InheritBuildId);
            }
            split_versioning(&mut older, &mut details);
        }
        K::StartChildWorkflowExecutionInitiatedV2 {
            inherit_build_id,
            versioning_override,
            ..
        } => {
            if *inherit_build_id {
                details.push(EventDetail::InheritBuildId);
            }
            if let Some(value) = versioning_override {
                details.push(EventDetail::ChildOverride(value.clone()));
            }
        }
        K::WorkflowTaskStarted {
            target_revision_number,
            worker_version,
            build_id_redirect_counter,
            ..
        } => {
            if *target_revision_number != 0
                || worker_version.is_some()
                || *build_id_redirect_counter != 0
            {
                details.push(EventDetail::WorkflowTaskStart {
                    target_revision_number: *target_revision_number,
                    worker_version: worker_version.clone(),
                    build_id_redirect_counter: *build_id_redirect_counter,
                });
            }
        }
        K::WorkflowTaskFailed { failure_cause, .. } => {
            if let WorkflowTaskFailedCause::Reported(cause) = failure_cause {
                details.push(EventDetail::ReportedCause(*cause));
                if let K::WorkflowTaskFailed { failure_cause, .. } = older.to_mut() {
                    *failure_cause = OLDER_CAUSE;
                }
            }
        }
        K::ActivityTaskScheduled {
            use_workflow_build_id,
            ..
        } => {
            if *use_workflow_build_id {
                details.push(EventDetail::ScheduledOnRunBuild);
            }
        }
        K::ActivityTaskStartedWithVersion {
            activity_id,
            scheduled_event_id,
            attempt,
            identity,
            request_id,
            last_failure,
            worker_version,
            build_id_redirect_counter,
        } => {
            details.push(EventDetail::ActivityStart {
                worker_version: worker_version.clone(),
                build_id_redirect_counter: *build_id_redirect_counter,
            });
            older = Cow::Owned(K::ActivityTaskStarted {
                activity_id: activity_id.clone(),
                scheduled_event_id: *scheduled_event_id,
                attempt: *attempt,
                identity: identity.clone(),
                request_id: request_id.clone(),
                last_failure: last_failure.clone(),
            });
        }
        K::SignalExternalWorkflowExecutionInitiatedChildOnly {
            workflow_task_completed_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            signal_name,
            input,
            header,
            control,
        } => {
            details.push(EventDetail::External {
                child_workflow_only: true,
                reason: None,
            });
            older = Cow::Owned(K::SignalExternalWorkflowExecutionInitiated {
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                namespace_id: *namespace_id,
                namespace: namespace.clone(),
                target_workflow_id: target_workflow_id.clone(),
                target_run_id: *target_run_id,
                signal_name: signal_name.clone(),
                input: input.clone(),
                header: header.clone(),
                control: control.clone(),
            });
        }
        K::RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
            workflow_task_completed_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            control,
        } => {
            details.push(EventDetail::External {
                child_workflow_only: true,
                reason: None,
            });
            older = Cow::Owned(K::RequestCancelExternalWorkflowExecutionInitiated {
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                namespace_id: *namespace_id,
                namespace: namespace.clone(),
                target_workflow_id: target_workflow_id.clone(),
                target_run_id: *target_run_id,
                control: control.clone(),
            });
        }
        K::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
            workflow_task_completed_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            control,
            child_workflow_only,
            reason,
        } => {
            details.push(EventDetail::External {
                child_workflow_only: *child_workflow_only,
                reason: Some(reason.clone()),
            });
            older = Cow::Owned(K::RequestCancelExternalWorkflowExecutionInitiated {
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                namespace_id: *namespace_id,
                namespace: namespace.clone(),
                target_workflow_id: target_workflow_id.clone(),
                target_run_id: *target_run_id,
                control: control.clone(),
            });
        }
        K::NexusOperationCanceledWithFailure {
            operation_id,
            scheduled_event_id,
            failure,
        } => {
            details.push(EventDetail::NexusCanceled);
            older = Cow::Owned(K::NexusOperationFailed {
                operation_id: operation_id.clone(),
                scheduled_event_id: *scheduled_event_id,
                failure: failure.clone(),
            });
        }
        K::WorkflowExecutionUpdateAcceptedV2 {
            update_id,
            update_name,
            accepted_request_sequencing_event_id,
            accepted_request,
        } => {
            details.push(EventDetail::UpdateAccepted(
                accepted_request
                    .as_ref()
                    .map(|request| RequestDetail::of(request, update_id, update_name)),
            ));
            let input = accepted_request
                .as_ref()
                .and_then(|request| request.input.clone());
            older = Cow::Owned(K::WorkflowExecutionUpdateAccepted {
                update_id: update_id.clone(),
                update_name: update_name.clone(),
                input: input.unwrap_or_default(),
                accepted_request_sequencing_event_id: *accepted_request_sequencing_event_id,
            });
        }
        K::WorkflowExecutionUpdateAdmittedV2 { request, origin } => {
            let (id, name) = (&request.update_id, &request.update_name);
            details.push(EventDetail::UpdateAdmitted(
                RequestDetail::of(request, id, name),
                *origin,
            ));
            older = Cow::Owned(K::WorkflowExecutionUpdateAdmitted {
                update_id: id.clone(),
                update_name: name.clone(),
                input: request.input.clone().unwrap_or_default(),
            });
        }
        K::WorkflowExecutionUpdateCompletedV2 { outcome, .. } => {
            if *outcome == UpdateEventOutcome::Empty {
                details.push(EventDetail::EmptyOutcome);
                if let K::WorkflowExecutionUpdateCompletedV2 { outcome, .. } = older.to_mut() {
                    *outcome = older_outcome(outcome);
                }
            }
        }
        K::WorkflowExecutionUpdateCompletedV3 {
            update_id,
            identity,
            update_name,
            accepted_event_id,
            outcome,
        } => {
            details.push(EventDetail::UpdateCompleted {
                identity: identity.clone(),
            });
            if *outcome == UpdateEventOutcome::Empty {
                details.push(EventDetail::EmptyOutcome);
            }
            older = Cow::Owned(K::WorkflowExecutionUpdateCompletedV2 {
                update_id: update_id.clone(),
                update_name: update_name.clone(),
                accepted_event_id: *accepted_event_id,
                outcome: older_outcome(outcome),
            });
        }
        K::WorkflowUpdateCallbacksAttached {
            workflow_update_options,
        } => {
            details.push(EventDetail::UpdateCallbacks(
                workflow_update_options.clone(),
            ));
            older = Cow::Owned(unchanged_options());
        }
        K::WorkflowExecutionOptionsUpdated {
            versioning_override,
            ..
        } => {
            if let FieldChange::Set(value) = versioning_override
                && let Some(substitute) = older_override(value)
            {
                details.push(EventDetail::OptionsOverride(value.clone()));
                if let K::WorkflowExecutionOptionsUpdated {
                    versioning_override,
                    ..
                } = older.to_mut()
                {
                    *versioning_override = FieldChange::Set(substitute);
                }
            }
        }
        // 0.9.1 has these kinds and everything in them. A limit of zero is the
        // business of `zero_limits`.
        K::WorkflowExecutionSignaled { .. }
        | K::WorkflowExecutionCancelRequested { .. }
        | K::WorkflowExecutionPaused { .. }
        | K::WorkflowExecutionUnpaused { .. }
        | K::WorkflowExecutionTerminated { .. }
        | K::WorkflowExecutionTimedOut { .. }
        | K::WorkflowTaskScheduled { .. }
        | K::WorkflowTaskCompleted { .. }
        | K::WorkflowTaskTimedOut { .. }
        | K::ActivityTaskStarted { .. }
        | K::ActivityTaskCompleted { .. }
        | K::ActivityTaskFailed { .. }
        | K::ActivityTaskTimedOut { .. }
        | K::ActivityTaskCanceled { .. }
        | K::ActivityTaskCancelRequested { .. }
        | K::TimerStarted { .. }
        | K::TimerCanceled { .. }
        | K::TimerFired { .. }
        | K::MarkerRecorded { .. }
        | K::StartChildWorkflowExecutionInitiated { .. }
        | K::StartChildWorkflowExecutionFailed { .. }
        | K::ChildWorkflowExecutionStarted { .. }
        | K::ChildWorkflowExecutionCompleted { .. }
        | K::ChildWorkflowExecutionFailed { .. }
        | K::ChildWorkflowExecutionCanceled { .. }
        | K::ChildWorkflowExecutionTerminated { .. }
        | K::ChildWorkflowExecutionTerminatedV2 { .. }
        | K::ChildWorkflowExecutionTimedOut { .. }
        | K::ChildWorkflowExecutionTimedOutV2 { .. }
        | K::SignalExternalWorkflowExecutionInitiated { .. }
        | K::SignalExternalWorkflowExecutionFailed { .. }
        | K::SignalExternalWorkflowExecutionFailedV2 { .. }
        | K::ExternalWorkflowExecutionSignaled { .. }
        | K::ExternalWorkflowExecutionSignaledV2 { .. }
        | K::RequestCancelExternalWorkflowExecutionInitiated { .. }
        | K::RequestCancelExternalWorkflowExecutionFailed { .. }
        | K::RequestCancelExternalWorkflowExecutionFailedV2 { .. }
        | K::ExternalWorkflowExecutionCancelRequested { .. }
        | K::NexusOperationScheduled { .. }
        | K::NexusOperationStarted { .. }
        | K::NexusOperationCompleted { .. }
        | K::NexusOperationFailed { .. }
        | K::NexusOperationCanceled { .. }
        | K::NexusOperationTimedOut { .. }
        | K::NexusOperationCancelRequested { .. }
        | K::NexusOperationCancelRequestCompleted { .. }
        | K::NexusOperationCancelRequestFailed { .. }
        | K::WorkflowExecutionUpdateAccepted { .. }
        | K::WorkflowExecutionUpdateAdmitted { .. }
        | K::WorkflowExecutionUpdateCompleted { .. }
        | K::WorkflowExecutionUpdateRejected { .. }
        | K::WorkflowPropertiesModified { .. }
        | K::UpsertWorkflowSearchAttributes { .. }
        | K::WorkflowExecutionCompleted { .. }
        | K::WorkflowExecutionFailed { .. }
        | K::WorkflowExecutionCanceled { .. } => {}
    }
    (older, details)
}

fn split_versioning(older: &mut Cow<'_, HistoryEventKind>, details: &mut Vec<EventDetail>) {
    let info = versioning_info!(&**older);
    let Some(info) = info.and_then(Option::as_ref) else {
        return;
    };
    let exact = info.versioning_override.as_ref();
    let substitute = exact.and_then(older_override);
    if substitute.is_none() && info.last_notified_revision == 0 && info.declined_revision == 0 {
        return;
    }
    details.push(EventDetail::Versioning {
        versioning_override: exact.filter(|_| substitute.is_some()).cloned(),
        last_notified_revision: info.last_notified_revision,
        declined_revision: info.declined_revision,
    });
    if substitute.is_some() {
        let info = versioning_info!(older.to_mut());
        if let Some(info) = info.and_then(Option::as_mut) {
            info.versioning_override = substitute;
        }
    }
}

/// 0.9.1 knows a result and a failure. For a response that sets neither, a
/// result without payloads completes the update as well.
fn older_outcome(exact: &UpdateEventOutcome) -> UpdateEventOutcome {
    match exact {
        UpdateEventOutcome::Success(_) | UpdateEventOutcome::Failure(_) => exact.clone(),
        UpdateEventOutcome::Empty => UpdateEventOutcome::Success(Payloads::default()),
    }
}

const MISFIT: &str = "event detail beside an event of another kind";
const NEEDLESS: &str = "event detail that says nothing";

/// Put one detail that [`split`] made back into the event beside it.
///
/// After an error the caller must discard the event.
pub(super) fn restore_kind(kind: &mut HistoryEventKind, detail: EventDetail) -> Checked {
    use HistoryEventKind as K;

    // Some details turn the event into one of another kind, which takes its
    // fields over.
    let hole = K::NexusOperationCancelRequestCompleted {
        requested_event_id: 0,
        scheduled_event_id: 0,
    };
    let mut older = replace(kind, hole);
    *kind = match detail {
        EventDetail::GroupMarkers(_)
        | EventDetail::UserMetadata(_)
        | EventDetail::ExactMetadata(_) => return Err(MISFIT),
        EventDetail::Start {
            inherited_build_id: inherited,
            source_version_stamp: stamp,
            expiration,
        } => {
            let K::WorkflowExecutionStartedV2 {
                inherited_build_id,
                source_version_stamp,
                ..
            } = &mut older
            else {
                return Err(MISFIT);
            };
            if inherited.is_none() && stamp.is_none() && expiration.is_none() {
                return Err(NEEDLESS);
            }
            *inherited_build_id = inherited;
            *source_version_stamp = stamp;
            match expiration {
                Some(time) => start_with_expiration(older, time)?,
                None => older,
            }
        }
        EventDetail::Versioning {
            versioning_override: exact,
            last_notified_revision,
            declined_revision,
        } => {
            let info = versioning_info!(&mut older);
            let info = info.and_then(Option::as_mut).ok_or(MISFIT)?;
            if exact.is_none() && last_notified_revision == 0 && declined_revision == 0 {
                return Err(NEEDLESS);
            }
            if let Some(exact) = exact {
                let substitute = older_override(&exact).ok_or(NEEDLESS)?;
                if info.versioning_override != Some(substitute) {
                    return Err("versioning override disagrees with its substitute");
                }
                info.versioning_override = Some(exact);
            }
            info.last_notified_revision = last_notified_revision;
            info.declined_revision = declined_revision;
            older
        }
        EventDetail::WorkflowTaskStart {
            target_revision_number: revision,
            worker_version: stamp,
            build_id_redirect_counter: redirects,
        } => {
            let K::WorkflowTaskStarted {
                target_revision_number,
                worker_version,
                build_id_redirect_counter,
                ..
            } = &mut older
            else {
                return Err(MISFIT);
            };
            if revision == 0 && stamp.is_none() && redirects == 0 {
                return Err(NEEDLESS);
            }
            *target_revision_number = revision;
            *worker_version = stamp;
            *build_id_redirect_counter = redirects;
            older
        }
        EventDetail::ScheduledOnRunBuild => {
            let K::ActivityTaskScheduled {
                use_workflow_build_id,
                ..
            } = &mut older
            else {
                return Err(MISFIT);
            };
            *use_workflow_build_id = true;
            older
        }
        EventDetail::ActivityStart {
            worker_version,
            build_id_redirect_counter,
        } => {
            let K::ActivityTaskStarted {
                activity_id,
                scheduled_event_id,
                attempt,
                identity,
                request_id,
                last_failure,
            } = older
            else {
                return Err(MISFIT);
            };
            K::ActivityTaskStartedWithVersion {
                activity_id,
                scheduled_event_id,
                attempt,
                identity,
                request_id,
                last_failure,
                worker_version,
                build_id_redirect_counter,
            }
        }
        EventDetail::InheritBuildId => {
            let (K::WorkflowExecutionContinuedAsNew {
                inherit_build_id, ..
            }
            | K::StartChildWorkflowExecutionInitiatedV2 {
                inherit_build_id, ..
            }) = &mut older
            else {
                return Err(MISFIT);
            };
            *inherit_build_id = true;
            older
        }
        EventDetail::ChildOverride(value) => {
            let K::StartChildWorkflowExecutionInitiatedV2 {
                versioning_override,
                ..
            } = &mut older
            else {
                return Err(MISFIT);
            };
            *versioning_override = Some(value);
            older
        }
        EventDetail::External {
            child_workflow_only,
            reason,
        } => restore_external(older, child_workflow_only, reason)?,
        EventDetail::NexusCanceled => {
            let K::NexusOperationFailed {
                operation_id,
                scheduled_event_id,
                failure,
            } = older
            else {
                return Err(MISFIT);
            };
            K::NexusOperationCanceledWithFailure {
                operation_id,
                scheduled_event_id,
                failure,
            }
        }
        EventDetail::UpdateAccepted(request) => {
            let K::WorkflowExecutionUpdateAccepted {
                update_id,
                update_name,
                input,
                accepted_request_sequencing_event_id,
            } = older
            else {
                return Err(MISFIT);
            };
            let accepted_request = match request {
                Some(request) => Some(request.request(&update_id, &update_name, input)?),
                None if input.0.is_empty() => None,
                None => return Err("arguments of an accepted update without a request"),
            };
            K::WorkflowExecutionUpdateAcceptedV2 {
                update_id,
                update_name,
                accepted_request_sequencing_event_id,
                accepted_request,
            }
        }
        EventDetail::UpdateAdmitted(request, origin) => {
            let K::WorkflowExecutionUpdateAdmitted {
                update_id,
                update_name,
                input,
            } = older
            else {
                return Err(MISFIT);
            };
            if request.update_id.is_some() || request.update_name.is_some() {
                return Err("admitted update request that contradicts its event");
            }
            K::WorkflowExecutionUpdateAdmittedV2 {
                request: request.request(&update_id, &update_name, input)?,
                origin,
            }
        }
        EventDetail::UpdateCompleted { identity } => {
            let K::WorkflowExecutionUpdateCompletedV2 {
                update_id,
                update_name,
                accepted_event_id,
                outcome,
            } = older
            else {
                return Err(MISFIT);
            };
            K::WorkflowExecutionUpdateCompletedV3 {
                update_id,
                identity,
                update_name,
                accepted_event_id,
                outcome,
            }
        }
        EventDetail::EmptyOutcome => {
            let (K::WorkflowExecutionUpdateCompletedV2 { outcome, .. }
            | K::WorkflowExecutionUpdateCompletedV3 { outcome, .. }) = &mut older
            else {
                return Err(MISFIT);
            };
            if *outcome != older_outcome(&UpdateEventOutcome::Empty) {
                return Err("empty update outcome beside another one");
            }
            *outcome = UpdateEventOutcome::Empty;
            older
        }
        EventDetail::UpdateCallbacks(workflow_update_options) => {
            if older != unchanged_options() {
                return Err("attached update callbacks beside another event");
            }
            K::WorkflowUpdateCallbacksAttached {
                workflow_update_options,
            }
        }
        EventDetail::OptionsOverride(exact) => {
            let K::WorkflowExecutionOptionsUpdated {
                versioning_override,
                ..
            } = &mut older
            else {
                return Err(MISFIT);
            };
            let substitute = older_override(&exact).ok_or(NEEDLESS)?;
            if *versioning_override != FieldChange::Set(substitute) {
                return Err("versioning override disagrees with its substitute");
            }
            *versioning_override = FieldChange::Set(exact);
            older
        }
        EventDetail::ReportedCause(cause) => {
            let K::WorkflowTaskFailed { failure_cause, .. } = &mut older else {
                return Err(MISFIT);
            };
            if *failure_cause != OLDER_CAUSE {
                return Err("reported cause without its substitute");
            }
            *failure_cause = WorkflowTaskFailedCause::Reported(cause);
            older
        }
    };
    Ok(())
}

fn restore_external(
    older: HistoryEventKind,
    child_workflow_only: bool,
    reason: Option<String>,
) -> Checked<HistoryEventKind> {
    use HistoryEventKind as K;

    Ok(match (older, reason) {
        (_, None) if !child_workflow_only => return Err(NEEDLESS),
        (
            K::SignalExternalWorkflowExecutionInitiated {
                workflow_task_completed_event_id,
                namespace_id,
                namespace,
                target_workflow_id,
                target_run_id,
                signal_name,
                input,
                header,
                control,
            },
            None,
        ) => K::SignalExternalWorkflowExecutionInitiatedChildOnly {
            workflow_task_completed_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            signal_name,
            input,
            header,
            control,
        },
        (
            K::RequestCancelExternalWorkflowExecutionInitiated {
                workflow_task_completed_event_id,
                namespace_id,
                namespace,
                target_workflow_id,
                target_run_id,
                control,
            },
            reason,
        ) => match reason {
            None => K::RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
                workflow_task_completed_event_id,
                namespace_id,
                namespace,
                target_workflow_id,
                target_run_id,
                control,
            },
            Some(reason) => K::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
                workflow_task_completed_event_id,
                namespace_id,
                namespace,
                target_workflow_id,
                target_run_id,
                control,
                child_workflow_only,
                reason,
            },
        },
        _ => return Err(MISFIT),
    })
}
