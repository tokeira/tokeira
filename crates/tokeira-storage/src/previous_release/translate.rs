//! The walk from a value of 1.32 to what 0.9.1 reads from its bytes.
//!
//! Each conversion takes both types apart without `..` and without a wildcard
//! arm, and puts 0.9.1's together. A field or a variant that 1.32 gains, or
//! one that a shared type gains, therefore stops the build here. The walk goes
//! through the whole value before it gives up, so that it finds every form.

use std::collections::{BTreeMap, BTreeSet, HashSet, btree_map::Entry};

use time::{Duration, OffsetDateTime};
use uuid::Uuid;

use super::{
    self as then,
    forms::{Form, Found, Part},
};

/// The types as they are now. The kernel and the shared crates reuse some
/// names of the registry, so its types are named one by one.
mod now {
    pub(super) use crate::{
        api::{
            ComputeConfig, ComputeConfigScalingGroup, ComputeProvider, ComputeScaler,
            DeploymentTaskQueueType, DrainageInfo, ProjectionContext, RoutingConfigUpdateState,
            StoredRoutingConfig, StoredVersion, StoredWorkerDeployment, VersionDrainageStatus,
            VersionMetadata, VersionTaskQueue, WorkerDeploymentVersionKey,
            WorkerDeploymentVersionStatus,
        },
        worker_compute::{WorkerComputeControllerRecord, WorkerComputeScalingGroupState},
    };
    pub(super) use tokeira_kernel::*;
    pub(super) use tokeira_types::*;
}

/// A type of 1.32 that 0.9.1 has a form of.
pub(super) trait Before {
    /// 0.9.1's type.
    type Before;

    /// What 0.9.1 reads from the bytes of this value, or `None` where it can't
    /// have such a value.
    fn before(&self, found: &mut Found) -> Option<Self::Before>;
}

macro_rules! convert {
    ($field:ident, $found:ident) => {
        $field.before($found)
    };
    ($field:ident, $found:ident, $how:expr) => {
        ($how)($field, $found)
    };
}

macro_rules! before_struct {
    ($($name:ident {
        $($field:ident $(= $how:expr)?),* $(,)?
    } $(+ |$found:ident| { $($added:ident => $note:expr,)* })?)*) => {$(
        impl Before for now::$name {
            type Before = then::$name;

            fn before(&self, found: &mut Found) -> Option<then::$name> {
                let now::$name { $($field,)* $($($added,)*)? } = self;
                $(
                    let $found = &mut *found;
                    $($note;)*
                )?
                $(let $field = convert!($field, found $(, $how)?);)*
                Some(then::$name { $($field: $field?,)* })
            }
        }
    )*};
}

/// An enum whose variants all have named fields. The arms after them say what
/// 0.9.1 reads for a variant that it doesn't have.
macro_rules! before_enum {
    ($($name:ident {
        $($variant:ident {
            $($field:ident $(= $how:expr)?),* $(,)?
        } $(+ |$found:ident| { $($added:ident => $note:expr,)* })?)*
    } $(+ |$fresh_found:ident| { $($fresh:pat => $fresh_before:expr,)* })?)*) => {$(
        impl Before for now::$name {
            type Before = then::$name;

            fn before(&self, found: &mut Found) -> Option<then::$name> {
                match self {
                    $(now::$name::$variant { $($field,)* $($($added,)*)? } => {
                        $(
                            let $found = &mut *found;
                            $($note;)*
                        )?
                        $(let $field = convert!($field, found $(, $how)?);)*
                        Some(then::$name::$variant { $($field: $field?,)* })
                    })*
                    $($($fresh => {
                        let $fresh_found = &mut *found;
                        $fresh_before
                    })*)?
                }
            }
        }
    )*};
}

/// An enum without fields. Its order is its stored form.
macro_rules! before_names {
    ($($name:ident { $($variant:ident),* $(,)? })*) => {$(
        impl Before for now::$name {
            type Before = then::$name;

            fn before(&self, _: &mut Found) -> Option<then::$name> {
                Some(match self {
                    $(now::$name::$variant => then::$name::$variant,)*
                })
            }
        }
    )*};
}

/// A newtype around something that has a form of its own.
macro_rules! before_newtype {
    ($($name:ident)*) => {$(
        impl Before for now::$name {
            type Before = then::$name;

            fn before(&self, found: &mut Found) -> Option<then::$name> {
                let now::$name(inner) = self;
                Some(then::$name(inner.before(found)?))
            }
        }
    )*};
}

/// Types that both releases share. The pattern and the types of its bindings
/// are the definition at the tag.
macro_rules! same {
    ($($type:ty = $pattern:pat => { $($field:ident: $of:ty),* $(,)? };)*) => {$(
        const _: fn($type) = |$pattern| {
            $(let _: $of = $field;)*
        };
        unchanged!($type);
    )*};
}

macro_rules! unchanged {
    ($($type:ty),* $(,)?) => {$(
        impl Before for $type {
            type Before = Self;

            fn before(&self, _: &mut Found) -> Option<Self> {
                Some(self.clone())
            }
        }
    )*};
}

unchanged!(bool, u8, u16, u32, u64, i32, i64, f32, f64);
unchanged!(String, Uuid, Duration, OffsetDateTime, HashSet<String>);

same! {
    tokeira_types::RunKey = tokeira_types::RunKey(id) => { id: Uuid };
    tokeira_types::RunId = tokeira_types::RunId(id) => { id: Uuid };
    tokeira_types::NamespaceId = tokeira_types::NamespaceId(id) => { id: Uuid };
    tokeira_types::IncarnationId = tokeira_types::IncarnationId(id) => { id: Uuid };
    tokeira_types::TransitionSeq = tokeira_types::TransitionSeq(seq) => { seq: u64 };
    tokeira_types::LogicalTaskSeq = tokeira_types::LogicalTaskSeq(seq) => { seq: u64 };
    tokeira_types::ArchetypeId = tokeira_types::ArchetypeId(id) => { id: u32 };
    tokeira_types::WorkflowId = tokeira_types::WorkflowId(id) => { id: String };
    tokeira_types::WorkflowType = tokeira_types::WorkflowType(name) => { name: String };
    tokeira_types::TaskQueueName = tokeira_types::TaskQueueName(name) => { name: String };
    tokeira_types::WorkerIdentity = tokeira_types::WorkerIdentity(name) => { name: String };
    tokeira_types::BuildId = tokeira_types::BuildId(id) => { id: String };
    tokeira_types::DeploymentId = tokeira_types::DeploymentId(id) => { id: String };
    tokeira_types::RequestId = tokeira_types::RequestId(id) => { id: String };
    tokeira_types::ScalingGroupId = tokeira_types::ScalingGroupId(id) => { id: String };
    crate::DeploymentName = crate::DeploymentName(name) => { name: String };
    crate::BuildId = crate::BuildId(id) => { id: String };
    crate::ConflictToken = crate::ConflictToken(token) => { token: [u8; 8] };
    tokeira_types::QueueKey = tokeira_types::QueueKey {
        namespace_id, task_queue, task_kind, deployment, build_id,
    } => {
        namespace_id: tokeira_types::NamespaceId,
        task_queue: tokeira_types::TaskQueueName,
        task_kind: tokeira_types::TaskKind,
        deployment: Option<tokeira_types::DeploymentId>,
        build_id: Option<tokeira_types::BuildId>,
    };
    tokeira_types::RetryPolicy = tokeira_types::RetryPolicy {
        initial_interval, backoff_coefficient, maximum_interval, maximum_attempts,
        non_retryable_error_types,
    } => {
        initial_interval: Duration,
        backoff_coefficient: f64,
        maximum_interval: Option<Duration>,
        maximum_attempts: u32,
        non_retryable_error_types: Vec<String>,
    };
    tokeira_kernel::Priority = tokeira_kernel::Priority {
        priority_key, fairness_key, fairness_weight,
    } => {
        priority_key: i32,
        fairness_key: String,
        fairness_weight: f32,
    };
    tokeira_types::ControllerInstanceKey = tokeira_types::ControllerInstanceKey {
        namespace_id, deployment_name, build_id,
    } => {
        namespace_id: tokeira_types::NamespaceId,
        deployment_name: tokeira_types::DeploymentId,
        build_id: tokeira_types::BuildId,
    };
}

// The inner array is private. `from_bytes` pins its type.
unchanged!(tokeira_types::ConfigurationFingerprint);
const _: fn([u8; 32]) -> tokeira_types::ConfigurationFingerprint =
    tokeira_types::ConfigurationFingerprint::from_bytes;

const _: () = {
    const fn index(kind: tokeira_types::TaskKind) -> u8 {
        match kind {
            tokeira_types::TaskKind::Workflow => 0,
            tokeira_types::TaskKind::Activity => 1,
        }
    }
    assert!(tokeira_types::TaskKind::Workflow as u8 == index(tokeira_types::TaskKind::Workflow));
    assert!(tokeira_types::TaskKind::Activity as u8 == index(tokeira_types::TaskKind::Activity));
};

impl<T: Before> Before for Option<T> {
    type Before = Option<T::Before>;

    fn before(&self, found: &mut Found) -> Option<Self::Before> {
        match self {
            Some(value) => value.before(found).map(Some),
            None => Some(None),
        }
    }
}

impl<T: Before> Before for Vec<T> {
    type Before = Vec<T::Before>;

    fn before(&self, found: &mut Found) -> Option<Self::Before> {
        let values: Vec<_> = self.iter().map(|value| value.before(found)).collect();
        values.into_iter().collect()
    }
}

impl<T: Before<Before: Ord>> Before for BTreeSet<T> {
    type Before = BTreeSet<T::Before>;

    fn before(&self, found: &mut Found) -> Option<Self::Before> {
        let values: Vec<_> = self.iter().map(|value| value.before(found)).collect();
        values.into_iter().collect()
    }
}

impl<K: Before<Before: Ord>, V: Before> Before for BTreeMap<K, V> {
    type Before = BTreeMap<K::Before, V::Before>;

    fn before(&self, found: &mut Found) -> Option<Self::Before> {
        let entries: Vec<_> = self
            .iter()
            .map(|(key, value)| (key.before(found), value.before(found)))
            .collect();
        entries
            .into_iter()
            .map(|(key, value)| Some((key?, value?)))
            .collect()
    }
}

/// Walk a field as a part with forms of its own.
fn within<T: Before>(part: Part) -> impl Fn(&T, &mut Found) -> Option<T::Before> {
    move |value, found| found.within(part, |found| value.before(found))
}

impl Before for now::Payload {
    type Before = then::Payload;

    fn before(&self, found: &mut Found) -> Option<then::Payload> {
        let now::Payload {
            data,
            metadata,
            external_payloads,
        } = self;
        // Both releases write a metadata value as its length and its bytes.
        // 0.9.1 reads them as text, so a record with a place for the exact
        // bytes has the text there that 0.9.1 makes of them.
        let binary = metadata
            .values()
            .any(|value| std::str::from_utf8(value).is_err());
        if binary {
            found.binary_metadata();
        }
        let external_payloads = external_payloads.before(found)?;
        if binary && !found.has_exact_metadata() {
            return None;
        }
        let text = |value: &Vec<u8>| String::from_utf8_lossy(value).into_owned();
        Some(then::Payload {
            data: data.clone(),
            metadata: metadata
                .iter()
                .map(|(key, value)| (key.clone(), text(value)))
                .collect(),
            external_payloads,
        })
    }
}

impl<T: Before> Before for now::RetiredField<T> {
    type Before = then::RetiredField<T::Before>;

    fn before(&self, _: &mut Found) -> Option<Self::Before> {
        // 1.32 writes the empty value, as 0.9.1 does.
        Some(then::RetiredField::default())
    }
}

/// 0.9.1 keeps one pending child for each workflow ID, and 1.32 gives it the
/// oldest. It never sees what the others hold.
fn oldest_children(
    children: &BTreeMap<i64, now::ChildWorkflowState>,
    found: &mut Found,
) -> Option<BTreeMap<tokeira_types::WorkflowId, then::ChildWorkflowState>> {
    let mut oldest = BTreeMap::new();
    // By initiating event, so the first of an ID is the oldest.
    for child in children.values() {
        match oldest.entry(child.child_workflow_id.clone()) {
            Entry::Vacant(entry) => {
                entry.insert(child.before(found));
            }
            Entry::Occupied(_) => found.note(Form::StateYoungerChild),
        }
    }
    oldest
        .into_iter()
        .map(|(id, child)| Some((id, child?)))
        .collect()
}

/// The starts that wait, without those whose override 0.9.1 doesn't have.
fn known_seeds(
    seeds: &BTreeMap<i64, now::ChildStartSeed>,
    found: &mut Found,
) -> Option<BTreeMap<i64, then::ChildStartSeed>> {
    seeds
        .iter()
        .filter_map(|(event, seed)| {
            let versioning = seed.versioning_info.as_ref();
            let hidden = versioning
                .and_then(|info| info.versioning_override.as_ref())
                .is_some_and(is_newer);
            let seed = found.within(Part::ChildSeed, |found| seed.before(found));
            (!hidden).then(|| Some((*event, seed?)))
        })
        .collect()
}

fn is_newer(value: &now::VersioningOverride) -> bool {
    match value {
        now::VersioningOverride::Pinned { .. } | now::VersioningOverride::AutoUpgrade => false,
        now::VersioningOverride::OneTime { .. }
        | now::VersioningOverride::PinnedUnrecognised { .. } => true,
    }
}

/// The build that 1.32 routes an activity to.
///
/// This says by hand what `WorkflowState::activity_dispatch_queue` does, so that
/// a change there shows up as a state that 0.9.1 reads in another way than the
/// list says.
fn routed_build(
    state: &now::WorkflowState,
    activity: &now::ActivityState,
) -> Option<tokeira_types::BuildId> {
    let own = activity.build_id.clone();
    if state.deployment.is_some() || activity.deployment.is_some() {
        return own.or_else(|| state.build_id.clone());
    }
    if state.effective_behavior() != now::VersioningBehavior::Unspecified {
        return None;
    }
    if own.as_ref().is_none_or(|build| !build.0.is_empty()) {
        return own;
    }
    match &activity.worker_versioning.offered_build {
        Some(now::OfferedBuild::Unversioned) => None,
        Some(now::OfferedBuild::Build(build)) => Some(build.clone()),
        None => {
            let stamp = state
                .versioning_info
                .as_ref()
                .and_then(|info| info.most_recent_worker_version_stamp.as_ref())
                .filter(|stamp| stamp.use_versioning)
                .map(|stamp| tokeira_types::BuildId(stamp.build_id.clone()));
            [state.build_id.clone(), stamp]
                .into_iter()
                .flatten()
                .find(|build| !build.0.is_empty())
        }
    }
}

/// Give each activity of a run without a deployment the build that it is routed
/// to, and the run none, so that 0.9.1 finds the same build. It takes the
/// activity's, or else the run's.
pub(super) fn route_activities(
    state: &now::WorkflowState,
    mut older: Option<&mut then::WorkflowState>,
    found: &mut Found,
) {
    if state.deployment.is_some() {
        return;
    }
    found.note_if(state.build_id.is_some(), Form::StateLegacyBuild);
    if let Some(older) = &mut older {
        older.build_id = None;
    }
    for (id, activity) in &state.activities {
        let routed = routed_build(state, activity);
        found.note_if(routed != activity.build_id, Form::StateActivityFollowsRun);
        if let Some(older) = &mut older {
            let activity = older.activities.get_mut(id).expect("the same activities");
            activity.build_id = routed;
        }
    }
}

/// 1.32 stores no limit for a zero in history, which means the same to it, and
/// says behind the events where the zero was. A state would hold it as it is,
/// but no event with a limit ever waits there: each comes from a start or from
/// a command of the workflow task (`is_externally_originated` in the kernel, at
/// the tag too).
fn history_limit(limit: &Option<Duration>, found: &mut Found) -> Option<Option<Duration>> {
    if found.event_waits() {
        return Some(*limit);
    }
    found.note_if(limit.is_some_and(Duration::is_zero), Form::HistoryZeroLimit);
    Some(limit.filter(|limit| !limit.is_zero()))
}

/// 0.9.1's field holds a named version only, and 1.32 writes no other there.
fn named_transition(
    transition: &Option<now::VersionTarget>,
    found: &mut Found,
) -> Option<Option<then::WorkerDeploymentVersionRef>> {
    match transition {
        None => Some(None),
        Some(now::VersionTarget::Deployment(version)) => version.before(found).map(Some),
        Some(now::VersionTarget::Unversioned) => {
            found.unversioned_transition();
            Some(None)
        }
    }
}

fn activity_versioning(versioning: &now::ActivityVersioning, found: &mut Found) {
    let now::ActivityVersioning {
        last_deployment,
        assignment,
        deployment_seen,
        offered_build,
    } = versioning;
    found.note_if(
        assignment.is_some() || *deployment_seen || offered_build.is_some(),
        Form::StateActivityBuild,
    );
    found.note_if(last_deployment.is_some(), Form::StateActivityDeployments);
}

/// The arguments in an update's request, which are all that the event of 0.9.1
/// holds of it. The rest goes behind the batch as it is.
fn update_arguments(
    request: Option<&now::AdmittedUpdateRequest>,
    found: &mut Found,
) -> Option<then::Payloads> {
    let Some(now::AdmittedUpdateRequest {
        update_id: _,
        identity: _,
        update_name: _,
        header: _,
        input: Some(input),
        request_id: _,
        completion_callbacks: _,
        links: _,
    }) = request
    else {
        return Some(then::Payloads::default());
    };
    input.before(found)
}

/// The options event that changes nothing.
fn unchanged_options() -> then::HistoryEventKind {
    then::HistoryEventKind::WorkflowExecutionOptionsUpdated {
        identity: String::new(),
        versioning_override: then::FieldChange::Unchanged,
        completion_callbacks: then::FieldChange::Unchanged,
        attached_completion_callbacks: Vec::new(),
        attached_links: Vec::new(),
        attached_request_id: None,
        priority: then::FieldChange::Unchanged,
    }
}

impl Before for now::VersioningOverride {
    type Before = then::VersioningOverride;

    fn before(&self, found: &mut Found) -> Option<then::VersioningOverride> {
        Some(match self {
            now::VersioningOverride::Pinned { version } => then::VersioningOverride::Pinned {
                version: version.before(found)?,
            },
            now::VersioningOverride::AutoUpgrade => then::VersioningOverride::AutoUpgrade,
            now::VersioningOverride::OneTime { target } => {
                found.one_time_override();
                then::VersioningOverride::Pinned {
                    version: target.before(found)?,
                }
            }
            now::VersioningOverride::PinnedUnrecognised {
                version,
                behavior: _,
            } => {
                found.unrecognised_override();
                then::VersioningOverride::Pinned {
                    version: found.version_for(version)?.before(found)?,
                }
            }
        })
    }
}

/// In a state, an unrecognised pin stands for no override where the run is on no
/// version.
fn older_override(
    value: &Option<now::VersioningOverride>,
    found: &mut Found,
) -> Option<Option<then::VersioningOverride>> {
    match value {
        Some(now::VersioningOverride::PinnedUnrecognised {
            version,
            behavior: _,
        }) if found.version_for(version).is_none() => {
            found.unrecognised_override();
            Some(None)
        }
        value => value.before(found),
    }
}

/// The same for an options event. Without a substitute it clears the override.
fn options_change(
    change: &now::FieldChange<now::VersioningOverride>,
    found: &mut Found,
) -> Option<then::FieldChange<then::VersioningOverride>> {
    let now::FieldChange::Set(value) = change else {
        return change.before(found);
    };
    let older = found.within(Part::OptionsEvent, |found| {
        older_override(&Some(value.clone()), found)
    })?;
    Some(older.map_or(then::FieldChange::Clear, then::FieldChange::Set))
}

impl Before for now::VersionTarget {
    type Before = then::VersionTarget;

    fn before(&self, found: &mut Found) -> Option<then::VersionTarget> {
        Some(match self {
            now::VersionTarget::Unversioned => then::VersionTarget::Unversioned,
            now::VersionTarget::Deployment(version) => {
                then::VersionTarget::Deployment(version.before(found)?)
            }
        })
    }
}

impl Before for now::ContinueAsNewVersioningBehavior {
    type Before = then::ContinueAsNewVersioningBehavior;

    fn before(&self, _: &mut Found) -> Option<Self::Before> {
        use then::ContinueAsNewVersioningBehavior as Then;
        Some(match self {
            Self::Unspecified => Then::Unspecified,
            Self::AutoUpgrade => Then::AutoUpgrade,
            Self::UseRampingVersion => Then::UseRampingVersion,
            Self::Unknown(behavior) => Then::Unknown(*behavior),
        })
    }
}

impl Before for now::WorkflowTaskProblem {
    type Before = then::WorkflowTaskProblem;

    fn before(&self, found: &mut Found) -> Option<then::WorkflowTaskProblem> {
        Some(match self {
            now::WorkflowTaskProblem::Failed(cause) => {
                then::WorkflowTaskProblem::Failed(cause.before(found)?)
            }
            now::WorkflowTaskProblem::TimedOutStartToClose => {
                then::WorkflowTaskProblem::TimedOutStartToClose
            }
        })
    }
}

macro_rules! failure_causes {
    ($($cause:ident),* $(,)?) => {
        impl Before for now::WorkflowTaskFailedCause {
            type Before = then::WorkflowTaskFailedCause;

            fn before(&self, found: &mut Found) -> Option<then::WorkflowTaskFailedCause> {
                match self {
                    $(Self::$cause => Some(then::WorkflowTaskFailedCause::$cause),)*
                    Self::Reported(_) => {
                        found.reported_cause();
                        Some(then::WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure)
                    }
                }
            }
        }
    };
}

failure_causes!(
    NonDeterminismError,
    BadScheduleActivityAttributes,
    BadStartTimerAttributes,
    BadCancelTimerAttributes,
    BadRecordMarkerAttributes,
    UnhandledCommand,
    BadRequestCancelActivityAttributes,
    WorkflowWorkerUnhandledFailure,
    BadSignalWorkflowExecutionAttributes,
    ResetWorkflow,
    ForceCloseCommand,
    GrpcMessageTooLarge,
    BadRequestCancelExternalWorkflowExecutionAttributes,
    BadUpdateWorkflowExecutionMessage,
    BadStartChildExecutionAttributes,
    BadContinueAsNewAttributes,
    BadSearchAttributes,
    PendingChildWorkflowsLimitExceeded,
    PendingActivitiesLimitExceeded,
    PendingSignalsLimitExceeded,
    PendingRequestCancelLimitExceeded,
    BadFailWorkflowExecutionAttributes,
    BadModifyWorkflowPropertiesAttributes,
    BadScheduleNexusOperationAttributes,
    PendingNexusOperationsLimitExceeded,
);

impl Before for now::UpdateEventOutcome {
    type Before = then::UpdateEventOutcome;

    fn before(&self, found: &mut Found) -> Option<then::UpdateEventOutcome> {
        Some(match self {
            now::UpdateEventOutcome::Success(result) => {
                then::UpdateEventOutcome::Success(result.before(found)?)
            }
            now::UpdateEventOutcome::Failure(failure) => {
                then::UpdateEventOutcome::Failure(failure.before(found)?)
            }
            now::UpdateEventOutcome::Empty => {
                found.event(Form::HistoryEmptyUpdateOutcome);
                then::UpdateEventOutcome::Success(then::Payloads::default())
            }
        })
    }
}

impl<T: Before> Before for now::FieldChange<T> {
    type Before = then::FieldChange<T::Before>;

    fn before(&self, found: &mut Found) -> Option<Self::Before> {
        Some(match self {
            now::FieldChange::Unchanged => then::FieldChange::Unchanged,
            now::FieldChange::Set(value) => then::FieldChange::Set(value.before(found)?),
            now::FieldChange::Clear => then::FieldChange::Clear,
        })
    }
}

impl Before for now::SearchAttrValue {
    type Before = then::SearchAttrValue;

    fn before(&self, _: &mut Found) -> Option<then::SearchAttrValue> {
        use then::SearchAttrValue as Then;
        Some(match self.clone() {
            Self::Keyword(value) => Then::Keyword(value),
            Self::KeywordList(values) => Then::KeywordList(values),
            Self::Int(value) => Then::Int(value),
            Self::Double(value) => Then::Double(value),
            Self::Bool(value) => Then::Bool(value),
            Self::Datetime(value) => Then::Datetime(value),
            Self::Text(value) => Then::Text(value),
        })
    }
}

before_newtype! { Payloads Headers Memo SearchAttributes MemoPatch SearchAttributesPatch }

before_names! {
    VersioningBehavior {
        Unspecified, Pinned, AutoUpgrade,
    }
    WorkflowTaskType {
        Normal, Speculative,
    }
    NexusOperationCancellationState {
        Unspecified, Scheduled, BackingOff, Succeeded, Failed,
    }
    ParentClosePolicy {
        Terminate, RequestCancel, Abandon,
    }
    CallbackTrigger {
        WorkflowClosed,
    }
    CallbackState {
        Standby, Scheduled, BackingOff, Failed, Succeeded, Blocked,
    }
    SuggestContinueAsNewReason {
        HistorySizeTooLarge, TooManyHistoryEvents, TooManyUpdates,
    }
    WorkflowIdReusePolicy {
        AllowDuplicate, AllowDuplicateFailedOnly, RejectDuplicate, TerminateIfRunning,
    }
    WorkflowTimeoutType {
        ExecutionTimeout, RunTimeout,
    }
    WorkflowTaskTimeoutType {
        StartToClose, ScheduleToStart,
    }
    RetryState {
        InProgress, NonRetryableFailure, Timeout, MaximumAttemptsReached, RetryPolicyNotSet,
        InternalServerError, CancelRequested,
    }
    NexusTimeoutType {
        ScheduleToClose, ScheduleToStart, StartToClose,
    }
    ContinueAsNewInitiator {
        Workflow, Retry, CronSchedule,
    }
    ExecutionStatus {
        Running, Paused, Completed, Failed, Cancelled, Terminated, ContinuedAsNew, TimedOut,
    }
    VisibilityLifecycleState {
        Open, Closed, Deleted,
    }
    WorkerComputeTaskType {
        Workflow, Activity, Nexus,
    }
    WorkerComputeProviderActionStatus {
        Pending, Claimed, Delivered, TerminalFailed, Superseded,
    }
    WorkerComputeHealth {
        Active, Disabled, UnsupportedProvider, UnsupportedScaler, InvalidConfiguration,
        ProviderRequestTooLarge, MisconfiguredEndpoint, CapacityLimited, DeliveryRetrying,
        DeliveryTerminalFailure, Inactive,
    }
    WorkerComputeGroupEligibility {
        Eligible, UnsupportedProvider, UnsupportedScaler,
    }
    WorkerComputeFailureCategory {
        NamespaceUnresolved, EndpointNotFound, Transport, RetryableHandler, NonRetryableHandler,
        OperationUnsuccessful, AsyncResponse, RequestTooLarge, InvalidResponsePayload,
        ResponseIdMismatch, Storage,
    }
    WorkerComputeControllerLifecycle {
        Active, CapacityLimited, Inactive,
    }
    WorkerDeploymentVersionStatus {
        Unspecified, Inactive, Current, Ramping, Draining, Drained, Created,
    }
    DeploymentTaskQueueType {
        Unspecified, Workflow, Activity, Nexus,
    }
    VersionDrainageStatus {
        Unspecified, Draining, Drained,
    }
    RoutingConfigUpdateState {
        Unspecified, InProgress, Completed,
    }
}

before_struct! {
    WorkflowState {
        run_key, namespace_id, workflow_id, run_id, workflow_type, task_queue, deployment,
        build_id, versioning_info, worker_deployment_name, used_worker_deployment_versions,
        status, transition_seq, last_event_id, external_payload_count,
        external_payload_size_bytes, completed_update_count, signal_count, outbound,
        activity_start_receipts, next_workflow_task_seq, pending_workflow_task,
        previous_started_event_id, workflow_task_attempt,
        workflow_task_attempts_since_last_success, last_workflow_task_problem, sticky, pause_info,
        cancel_requested, wft_stamp, memo, search_attributes, workflow_execution_timeout,
        workflow_run_timeout, workflow_task_timeout, retry_policy, attempt,
        first_execution_run_id, original_execution_run_id, reset_run_id, parent_run_key,
        parent_workflow_id, parent_run_id, parent_namespace_id, parent_namespace_name,
        parent_initiated_event_id, root_workflow_id, root_run_id, last_completion_result,
        activities, timers, children = oldest_children, pending_external_signals,
        pending_external_cancels, pending_updates, admitted_updates, history_admitted_updates,
        completed_updates, pending_nexus_operations, completion_callbacks, user_metadata, links,
        workflow_start_delay, priority, started_at, first_run_started_at, closed_at, close_result,
        close_failure, request_id_infos, buffered_events = within(Part::BufferedEvent),
        auto_reset_points,
    } + |found| {
        inherited_build_id => found.note_if(
            inherited_build_id.is_some(),
            Form::StateInheritedBuild,
        ),
        workflow_task_build => found.note_if(
            workflow_task_build.is_some(),
            Form::StateWorkflowTaskBuild,
        ),
        workflow_task_redirect_counter => found.note_if(
            *workflow_task_redirect_counter != 0,
            Form::StateWorkflowTaskBuild,
        ),
        closed_children_for_describe => found.note_if(
            closed_children_for_describe.is_some(),
            Form::StateChildrenAtClose,
        ),
        held_update_callbacks => found.note_if(
            !held_update_callbacks.is_empty(),
            Form::StateHeldCallbacks,
        ),
    }
    WorkflowVersioningInfo {
        behavior, deployment_version, versioning_override = older_override,
        version_transition = named_transition,
        revision_number, continue_as_new_initial_versioning_behavior, build_id_search_attributes,
        most_recent_worker_version_stamp, last_notified_target_version,
        declined_target_version_upgrade,
    } + |found| {
        last_notified_revision => found.target_revision(*last_notified_revision),
        declined_revision => found.target_revision(*declined_revision),
    }
    WorkerDeploymentVersionRef {
        deployment_name, build_id,
    }
    UserMetadata {
        summary, details,
    }
    TimerState {
        timer_id, started_event_id, fire_at,
    }
    RequestIdInfo {
        event_id, event_type, buffered,
    }
    PendingWorkflowTask {
        original_scheduled_at, logical_seq, scheduled_event_id, scheduled_at, started_event_id,
        started_at, attempt, schedule_to_start_deadline, task_type,
        target_worker_deployment_version_changed, target_version_changed_enabled,
        target_deployment_version, advice,
    } + |found| {
        target_revision_number => {
            // Only a started task's revision is stored.
            if started_event_id.is_some() {
                found.target_revision(*target_revision_number);
            }
        },
    }
    RecordedAdvice {
        history_size_bytes, suggest_continue_as_new, suggest_continue_as_new_reasons,
    }
    PendingUpdate {
        update_id, accepted_event_id, name,
    }
    PendingNexusOperation {
        operation_id, scheduled_event_id, endpoint, service, operation, schedule_to_close_timeout,
        schedule_to_start_timeout, start_to_close_timeout, scheduled_at, started, started_at,
        attempt, last_attempt_failure, next_attempt_at, operation_token, input, cancellation,
    } + |found| {
        delivery_stopped => found.nexus_attempt(*delivery_stopped),
        last_attempt_complete_time => found.nexus_attempt(last_attempt_complete_time.is_some()),
    }
    NexusOperationCancellation {
        requested_event_id, requested_time, state, attempt, last_attempt_complete_time,
        last_attempt_failure, next_attempt_at,
    }
    PendingExternalSignal {
        initiated_event_id, target_namespace_id, target_namespace, target_workflow_id,
        target_run_id, signal_name,
    }
    PendingExternalCancel {
        initiated_event_id, target_namespace_id, target_namespace, target_workflow_id,
        target_run_id,
    }
    PauseInfo {
        pause_time, identity, reason, request_id,
    }
    OutboundState {
        version, child_seeds = known_seeds, child_releases, child_gate,
        legacy_child_policies, legacy_adopted_children, reset_request_id,
    }
    ChildStartSeed {
        child_run_id, request_id, prepared_at, parent_namespace_name, root_workflow_id,
        root_run_id, effective_priority, versioning_info,
    }
    ChildStartGate {
        parent_run_key, initiating_event, first_child_run_id, released,
    }
    ChildReleaseState {
        namespace_id, workflow_id, initiating_event, child_run_id, parent_started_event_id,
        parent_close_policy,
    }
    CompletionCallback {
        spec, links, trigger, registration_time, state, attempt, last_attempt_failure,
        next_attempt_at, last_attempt_complete_time,
    }
    ChildWorkflowState {
        child_workflow_id, namespace_id, namespace, workflow_type, header, child_run_id,
        initiated_event_id, started_event_id, parent_close_policy,
    }
    BufferedEvent {
        admitted_at, kind, principal,
    }
    AutoResetPoint {
        binary_checksum, build_id, run_id, first_workflow_task_completed_id, create_time,
        expire_time, resettable,
    }
    ActivityState {
        activity_id, activity_type, schedule_event_id, task_queue, deployment, build_id,
        retired_input, retired_header, attempt, retry_policy, schedule_to_close_timeout,
        schedule_to_start_timeout, start_to_close_timeout, heartbeat_timeout, scheduled_at,
        current_attempt_scheduled_at, started_at, started_event_id, last_failure,
        started_identity, retry_last_worker_identity, heartbeat_details, cancel_requested,
        pause_info, stamp, activity_reset, reset_heartbeats, priority, last_attempt_complete_time,
        last_heartbeat_at,
    } + |found| {
        kept_retry_expiration => found.note_if(
            kept_retry_expiration.is_some(),
            Form::StateRetryExpirations,
        ),
        worker_versioning => activity_versioning(worker_versioning, found),
        pause_request_id => {
            // The ID is stored only beside the pause it belongs to.
            found.note_if(
                pause_info.is_some() && !pause_request_id.is_empty(),
                Form::StatePauseIds,
            );
        },
    }
    ActivityPauseInfo {
        pause_time, identity, reason, rule_id,
    }
    ActivityStartReceipt {
        request_id, schedule_event_id, attempt, offered_stamp, worker_identity, selected_queue,
        dispatch_revision,
    }
    WorkerVersionStamp {
        build_id, use_versioning,
    }
    WorkflowTaskWorkerVersion {
        binary_checksum, stamp,
    }
    ExternalWorkflowExecution {
        namespace_id, workflow_id, run_id,
    }
    ExternalResolutionMetadata {
        workflow_task_completed_event_id, control,
    }
    HistoryEvent {
        event_id, happened_at, kind,
    } + |found| {
        event_group_markers => found.note_if(
            !event_group_markers.is_empty(),
            Form::HistoryEventGroupMarkers,
        ),
        user_metadata => found.note_if(user_metadata.is_some(), Form::HistoryUserMetadata),
    }
    ExternalPayloadDetail {
        size_bytes,
    }
    StickyAffinity {
        worker_identity, sticky_queue, schedule_to_start_timeout,
    }
    EventPrincipal {
        principal_type, name,
    }
    ProjectionContext {
        archetype_id, namespace_id, business_id, authority_epoch, status_keyword, lifecycle_state,
        workflow_id, run_id, workflow_type, task_queue, execution_status, start_time, update_time,
        execution_time, close_time, history_length, execution_duration, state_transition_count,
        transition_count, history_size_bytes, parent_workflow_id, parent_run_id, root_workflow_id,
        root_run_id, search_attr_generation, memo, search_attributes,
    }
    StoredWorkerDeployment {
        namespace_id, name, create_time, routing_config, last_modifier_identity, manager_identity,
        routing_config_update_state, versions, conflict_token, create_request_ids,
    } + |found| {
        queue_routing => found.note_if(!queue_routing.is_empty(), Form::DeploymentQueueRouting),
        public_conflict_token => found.note_if(
            public_conflict_token.is_some(),
            Form::DeploymentPublicToken,
        ),
    }
    StoredVersion {
        build_id, status, create_time, routing_changed_time, current_since_time,
        ramping_since_time, first_activation_time, last_current_time, last_deactivation_time,
        ramp_percentage, drainage_info, metadata, compute_config, last_modifier_identity,
        polled_task_queues, create_request_ids, compute_config_request_ids,
    }
    VersionTaskQueue {
        name, task_queue_type,
    }
    VersionMetadata {
        entries,
    }
    DrainageInfo {
        status, last_changed_time, last_checked_time,
    }
    ComputeConfig {
        scaling_groups,
    }
    ComputeConfigScalingGroup {
        task_queue_types, provider, scaler,
    }
    ComputeScaler {
        scaler_type, details,
    }
    ComputeProvider {
        provider_type, details, nexus_endpoint,
    }
    StoredRoutingConfig {
        current_version, ramping_version, ramping_version_percentage, ramping_to_unversioned,
        current_version_changed_time, ramping_version_changed_time,
        ramping_version_percentage_changed_time, revision_number, current_version_revision_number,
        ramping_version_revision_number,
    }
    WorkerDeploymentVersionKey {
        deployment_name, build_id,
    }
    WorkerComputeControllerRecord {
        format_version, key, namespace_name, revision, lifecycle, slot, owner, owner_epoch,
        lease_until, groups, next_metrics_poll_at, reconciled_at,
    } + |found| {
        provider_check => found.note_if(provider_check.is_some(), Form::ControllerProviderCheck),
    }
    WorkerComputeScalingGroupState {
        fingerprint, effective_task_types, eligibility, health, activation_fingerprint,
        activation_status, last_scale_up_at, prior_dispatch_rates, last_action_id,
        last_failure_category,
    }
}

before_enum! {
    Link {
        WorkflowEvent { namespace, workflow_id, run_id, reference }
        BatchJob { job_id }
        Activity { namespace, activity_id, run_id }
        NexusOperation { namespace, operation_id, run_id }
    }
    LinkWorkflowEventReference {
        Event { event_id, event_type }
        RequestId { request_id, event_type }
    }
    CallbackSpec {
        Nexus { url, header }
    }
}

before_enum! {
    HistoryEventKind {
        WorkflowExecutionStarted {
            workflow_type, task_queue, input, header, memo, search_attributes, request_id,
            identity, continued_execution_run_id, first_execution_run_id, retry_policy, initiator,
            attempt, workflow_execution_timeout = history_limit,
            workflow_run_timeout = history_limit, workflow_task_timeout,
            parent_workflow_id, parent_run_id, parent_namespace_id, parent_namespace_name,
            parent_initiated_event_id, root_workflow_id, root_run_id, original_execution_run_id,
            continued_failure, last_completion_result, cron_schedule, workflow_start_delay,
            completion_callbacks, user_metadata, links, priority, versioning_info =
            within(Part::StartEvent), worker_deployment_name,
        }
        WorkflowExecutionSignaled {
            signal_name, input, header, links, request_id, identity,
        }
        WorkflowExecutionCancelRequested {
            reason, external_workflow_execution, external_initiated_event_id, identity,
            request_id, links,
        }
        WorkflowExecutionPaused {
            identity, reason, request_id,
        }
        WorkflowExecutionUnpaused {
            identity, reason, request_id,
        }
        WorkflowExecutionTerminated {
            reason, details, identity, links,
        }
        WorkflowExecutionTimedOut {
            timeout_type, retry_state, new_execution_run_id,
        }
        WorkflowTaskScheduled {
            logical_seq, task_queue, workflow_task_timeout, attempt,
        }
        WorkflowTaskStarted {
            logical_seq, scheduled_event_id, attempt, identity, request_id, history_size_bytes,
            suggest_continue_as_new, suggest_continue_as_new_reasons,
            target_worker_deployment_version_changed, target_version_changed_enabled,
            target_deployment_version,
        } + |found| {
            target_revision_number => found.event_if(
                *target_revision_number != 0,
                Form::HistoryTaskStartDetails,
            ),
            worker_version => found.event_if(worker_version.is_some(), Form::HistoryTaskStartDetails),
            build_id_redirect_counter => found.event_if(
                *build_id_redirect_counter != 0,
                Form::HistoryTaskStartDetails,
            ),
        }
        WorkflowTaskCompleted {
            logical_seq, scheduled_event_id, started_event_id, identity, sdk_metadata,
            metering_metadata, worker_version, versioning_behavior, deployment_version,
            worker_deployment_name,
        }
        WorkflowTaskFailed {
            logical_seq, scheduled_event_id, started_event_id, failure_cause, failure_details,
            identity, base_run_id, new_run_id, fork_event_version, fork_event_id,
        }
        WorkflowTaskTimedOut {
            logical_seq, scheduled_event_id, started_event_id, timeout_type,
        }
        ActivityTaskScheduled {
            workflow_task_completed_event_id, activity_id, activity_type, task_queue, input,
            header, retry_policy, schedule_to_close_timeout, schedule_to_start_timeout,
            start_to_close_timeout, heartbeat_timeout, priority,
        } + |found| {
            use_workflow_build_id => found.event_if(
                *use_workflow_build_id,
                Form::HistoryScheduledOnRunBuild,
            ),
        }
        ActivityTaskStarted {
            activity_id, scheduled_event_id, attempt, identity, request_id, last_failure,
        }
        ActivityTaskCompleted {
            activity_id, scheduled_event_id, started_event_id, identity, result,
        }
        ActivityTaskFailed {
            activity_id, scheduled_event_id, started_event_id, identity, retry_state, failure,
        }
        ActivityTaskTimedOut {
            activity_id, scheduled_event_id, started_event_id, timeout_type, retry_state, failure,
        }
        ActivityTaskCanceled {
            activity_id, scheduled_event_id, started_event_id, identity, details,
        }
        TimerStarted {
            workflow_task_completed_event_id, timer_id, fire_at,
        }
        MarkerRecorded {
            workflow_task_completed_event_id, marker_name, details, failure, header,
        }
        TimerCanceled {
            workflow_task_completed_event_id, timer_id, started_event_id,
        }
        TimerFired {
            timer_id, started_event_id,
        }
        ActivityTaskCancelRequested {
            workflow_task_completed_event_id, activity_id, scheduled_event_id,
        }
        StartChildWorkflowExecutionInitiated {
            workflow_task_completed_event_id, child_workflow_id, workflow_type, task_queue, input,
            namespace_id, namespace, header, memo, search_attributes,
            workflow_execution_timeout = history_limit, workflow_run_timeout = history_limit,
            workflow_task_timeout, retry_policy, cron_schedule, parent_close_policy, priority,
        }
        ChildWorkflowExecutionStarted {
            child_workflow_id, child_run_id, workflow_type, initiated_event_id, namespace_id,
            namespace, header,
        }
        StartChildWorkflowExecutionFailed {
            child_workflow_id, initiated_event_id, namespace_id, namespace, workflow_type, cause,
        }
        ChildWorkflowExecutionCompleted {
            child_workflow_id, namespace_id, namespace, child_run_id, workflow_type, result,
            initiated_event_id, started_event_id,
        }
        ChildWorkflowExecutionFailed {
            child_workflow_id, namespace_id, namespace, child_run_id, workflow_type, retry_state,
            failure, initiated_event_id, started_event_id,
        }
        ChildWorkflowExecutionCanceled {
            child_workflow_id, namespace_id, namespace, child_run_id, workflow_type, details,
            initiated_event_id, started_event_id,
        }
        ChildWorkflowExecutionTerminated {
            child_workflow_id, namespace_id, namespace, workflow_type, initiated_event_id,
            started_event_id,
        }
        ChildWorkflowExecutionTimedOut {
            child_workflow_id, namespace_id, namespace, workflow_type, retry_state,
            initiated_event_id, started_event_id,
        }
        SignalExternalWorkflowExecutionInitiated {
            workflow_task_completed_event_id, namespace_id, namespace, target_workflow_id,
            target_run_id, signal_name, input, header, control,
        }
        ExternalWorkflowExecutionSignaled {
            initiated_event_id, namespace_id, namespace, target_workflow_id, target_run_id,
        }
        SignalExternalWorkflowExecutionFailed {
            initiated_event_id, namespace_id, namespace, target_workflow_id, target_run_id, cause,
        }
        RequestCancelExternalWorkflowExecutionInitiated {
            workflow_task_completed_event_id, namespace_id, namespace, target_workflow_id,
            target_run_id, control,
        }
        ExternalWorkflowExecutionCancelRequested {
            initiated_event_id, namespace_id, namespace, target_workflow_id, target_run_id,
        }
        RequestCancelExternalWorkflowExecutionFailed {
            initiated_event_id, namespace_id, namespace, target_workflow_id, target_run_id, cause,
        }
        NexusOperationScheduled {
            workflow_task_completed_event_id, operation_id, endpoint, endpoint_id, service,
            operation, input, nexus_header, schedule_to_close_timeout, schedule_to_start_timeout,
            start_to_close_timeout,
        }
        NexusOperationStarted {
            operation_id, scheduled_event_id, operation_token, links,
        }
        NexusOperationCompleted {
            operation_id, scheduled_event_id, result, links,
        }
        NexusOperationFailed {
            operation_id, scheduled_event_id, failure,
        }
        NexusOperationCanceled {
            operation_id, scheduled_event_id, endpoint, service, operation, operation_token,
        }
        NexusOperationTimedOut {
            operation_id, scheduled_event_id, endpoint, service, operation, operation_token,
            timeout_type,
        }
        NexusOperationCancelRequested {
            scheduled_event_id, workflow_task_completed_event_id,
        }
        NexusOperationCancelRequestCompleted {
            requested_event_id, scheduled_event_id,
        }
        NexusOperationCancelRequestFailed {
            requested_event_id, scheduled_event_id, failure,
        }
        WorkflowExecutionUpdateAccepted {
            update_id, update_name, input, accepted_request_sequencing_event_id,
        }
        WorkflowExecutionUpdateCompleted {
            update_id, result, accepted_event_id,
        }
        WorkflowExecutionUpdateRejected {
            update_id, failure, rejected_request_message_id, rejected_request_sequencing_event_id,
        }
        WorkflowExecutionOptionsUpdated {
            identity, versioning_override = options_change, completion_callbacks,
            attached_completion_callbacks, attached_links, attached_request_id, priority,
        }
        WorkflowExecutionCompleted {
            workflow_task_completed_event_id, result, new_execution_run_id,
        }
        WorkflowExecutionFailed {
            workflow_task_completed_event_id, failure, retry_state, attempt, new_execution_run_id,
        }
        WorkflowExecutionContinuedAsNew {
            workflow_task_completed_event_id, new_run_id, workflow_type, task_queue, input, memo,
            search_attributes, workflow_execution_timeout = history_limit,
            workflow_run_timeout = history_limit, workflow_task_timeout, retry_policy, initiator,
            failure, last_completion_result,
            backoff_start_interval, cron_schedule, header, initial_versioning_behavior,
            successor_versioning_info = within(Part::StartEvent),
        } + |found| {
            inherit_build_id => found.event_if(*inherit_build_id, Form::HistoryInheritBuild),
        }
        WorkflowExecutionCanceled {
            workflow_task_completed_event_id, details,
        }
        WorkflowExecutionUpdateCompletedV2 {
            update_id, update_name, accepted_event_id, outcome,
        }
        WorkflowExecutionStartedV2 {
            workflow_type, task_queue, input, header, memo, search_attributes, request_id,
            identity, continued_execution_run_id, first_execution_run_id, retry_policy, initiator,
            attempt, workflow_execution_timeout = history_limit,
            workflow_run_timeout = history_limit, workflow_task_timeout,
            parent_workflow_id, parent_run_id, parent_namespace_id, parent_namespace_name,
            parent_initiated_event_id, root_workflow_id, root_run_id, original_execution_run_id,
            continued_failure, last_completion_result, cron_schedule, workflow_start_delay,
            completion_callbacks, user_metadata, links, priority, versioning_info =
            within(Part::StartEvent), worker_deployment_name, eager_execution_accepted,
        } + |found| {
            inherited_build_id => found.event_if(
                inherited_build_id.is_some(),
                Form::HistoryInheritedBuild,
            ),
            source_version_stamp => found.event_if(
                source_version_stamp.is_some(),
                Form::HistorySourceStamp,
            ),
        }
        WorkflowExecutionUpdateAdmitted {
            update_id, update_name, input,
        }
        WorkflowPropertiesModified {
            workflow_task_completed_event_id, patch,
        }
        UpsertWorkflowSearchAttributes {
            workflow_task_completed_event_id, patch,
        }
        StartChildWorkflowExecutionInitiatedV2 {
            workflow_task_completed_event_id, child_workflow_id, workflow_type, task_queue, input,
            namespace_id, namespace, header, memo, search_attributes,
            workflow_execution_timeout = history_limit, workflow_run_timeout = history_limit,
            workflow_task_timeout, retry_policy, cron_schedule, parent_close_policy, priority,
            reuse_policy,
        } + |found| {
            inherit_build_id => found.event_if(*inherit_build_id, Form::HistoryInheritBuild),
            versioning_override => found.event_if(
                versioning_override.is_some(),
                Form::HistoryChildOverride,
            ),
        }
        ExternalWorkflowExecutionSignaledV2 {
            initiated_event_id, namespace_id, namespace, target_workflow_id, target_run_id,
            metadata,
        }
        SignalExternalWorkflowExecutionFailedV2 {
            initiated_event_id, namespace_id, namespace, target_workflow_id, target_run_id, cause,
            metadata,
        }
        RequestCancelExternalWorkflowExecutionFailedV2 {
            initiated_event_id, namespace_id, namespace, target_workflow_id, target_run_id, cause,
            metadata,
        }
        ChildWorkflowExecutionTerminatedV2 {
            child_workflow_id, namespace_id, namespace, child_run_id, workflow_type,
            initiated_event_id, started_event_id,
        }
        ChildWorkflowExecutionTimedOutV2 {
            child_workflow_id, namespace_id, namespace, child_run_id, workflow_type, retry_state,
            initiated_event_id, started_event_id,
        }
    } + |found| {
        now::HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
            update_id,
            update_name,
            accepted_request_sequencing_event_id,
            accepted_request,
        } => {
            found.event(Form::HistoryUpdateAccepted);
            Some(then::HistoryEventKind::WorkflowExecutionUpdateAccepted {
                update_id: update_id.clone(),
                update_name: update_name.clone(),
                input: update_arguments(accepted_request.as_ref(), found)?,
                accepted_request_sequencing_event_id: *accepted_request_sequencing_event_id,
            })
        },
        now::HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 { request, origin: _ } => {
            found.event(Form::HistoryUpdateAdmitted);
            Some(then::HistoryEventKind::WorkflowExecutionUpdateAdmitted {
                update_id: request.update_id.clone(),
                update_name: request.update_name.clone(),
                input: update_arguments(Some(request), found)?,
            })
        },
        now::HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
            update_id,
            identity: _,
            update_name,
            accepted_event_id,
            outcome,
        } => {
            found.event(Form::HistoryUpdateCompleted);
            Some(then::HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
                update_id: update_id.clone(),
                update_name: update_name.clone(),
                accepted_event_id: *accepted_event_id,
                outcome: outcome.before(found)?,
            })
        },
        now::HistoryEventKind::WorkflowUpdateCallbacksAttached { workflow_update_options: _ } => {
            found.event(Form::HistoryUpdateCallbacks);
            Some(unchanged_options())
        },
        now::HistoryEventKind::NexusOperationCanceledWithFailure {
            operation_id,
            scheduled_event_id,
            failure,
        } => {
            found.event(Form::HistoryNexusCancelFailure);
            Some(then::HistoryEventKind::NexusOperationFailed {
                operation_id: operation_id.clone(),
                scheduled_event_id: *scheduled_event_id,
                failure: failure.before(found)?,
            })
        },
        now::HistoryEventKind::ActivityTaskStartedWithVersion {
            activity_id,
            scheduled_event_id,
            attempt,
            identity,
            request_id,
            last_failure,
            worker_version: _,
            build_id_redirect_counter: _,
        } => {
            found.event(Form::HistoryActivityWorkerVersion);
            Some(then::HistoryEventKind::ActivityTaskStarted {
                activity_id: activity_id.clone(),
                scheduled_event_id: *scheduled_event_id,
                attempt: *attempt,
                identity: identity.clone(),
                request_id: request_id.clone(),
                last_failure: last_failure.before(found)?,
            })
        },
        now::HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly {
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
            found.event(Form::HistoryChildOnlyRequest);
            Some(then::HistoryEventKind::SignalExternalWorkflowExecutionInitiated {
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                namespace_id: *namespace_id,
                namespace: namespace.clone(),
                target_workflow_id: target_workflow_id.clone(),
                target_run_id: *target_run_id,
                signal_name: signal_name.clone(),
                input: input.before(found)?,
                header: header.before(found)?,
                control: control.clone(),
            })
        },
        now::HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
            workflow_task_completed_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            control,
        } => {
            found.event(Form::HistoryChildOnlyRequest);
            Some(then::HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated {
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                namespace_id: *namespace_id,
                namespace: namespace.clone(),
                target_workflow_id: target_workflow_id.clone(),
                target_run_id: *target_run_id,
                control: control.clone(),
            })
        },
        now::HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
            workflow_task_completed_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            control,
            child_workflow_only,
            reason: _,
        } => {
            found.event(Form::HistoryCancelReason);
            found.event_if(*child_workflow_only, Form::HistoryChildOnlyRequest);
            Some(then::HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated {
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                namespace_id: *namespace_id,
                namespace: namespace.clone(),
                target_workflow_id: target_workflow_id.clone(),
                target_run_id: *target_run_id,
                control: control.clone(),
            })
        },
        start @ now::HistoryEventKind::WorkflowExecutionStartedV3 { .. } => {
            found.event(Form::HistoryStartedV3);
            without_deadline(start).before(found)
        },
    }
}

macro_rules! start_without_deadline {
    ($($field:ident),* $(,)?) => {
        /// The start of a run without the deadline that it recorded, which is a
        /// kind of both releases.
        ///
        /// # Panics
        ///
        /// Panics for another kind.
        fn without_deadline(start: &now::HistoryEventKind) -> now::HistoryEventKind {
            let now::HistoryEventKind::WorkflowExecutionStartedV3 {
                $($field,)*
                workflow_execution_expiration_time: _,
            } = start
            else {
                panic!("not a start with a deadline: {start:?}");
            };
            now::HistoryEventKind::WorkflowExecutionStartedV2 { $($field: $field.clone(),)* }
        }
    };
}

start_without_deadline! {
    inherited_build_id, source_version_stamp, workflow_type, task_queue, input, header, memo,
    search_attributes, request_id, identity, continued_execution_run_id, first_execution_run_id,
    retry_policy, initiator, attempt, workflow_execution_timeout, workflow_run_timeout,
    workflow_task_timeout, parent_workflow_id, parent_run_id, parent_namespace_id,
    parent_namespace_name, parent_initiated_event_id, root_workflow_id, root_run_id,
    original_execution_run_id, continued_failure, last_completion_result, cron_schedule,
    workflow_start_delay, completion_callbacks, user_metadata, links, priority, versioning_info,
    worker_deployment_name, eager_execution_accepted,
}
