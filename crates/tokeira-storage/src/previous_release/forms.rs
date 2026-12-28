//! What 1.32 stores and 0.9.1 can't take: one [`Form`] for each.
//!
//! The functions say which forms a value of 1.32 holds, and what 0.9.1 gets
//! when it reads the value's bytes. `translate` does the work. It
//! names every field and every variant of both releases, so a new one doesn't
//! compile until someone has said what 0.9.1 makes of it. That doesn't show an
//! old value with a new meaning, so the tests also compare the work rows that
//! both releases derive from a run.
//!
//! For a run's state and its history this is a second account of what the codec
//! writes. Nothing here asks the codec, so the two check each other.
//!
//! The second version of an outbound intent isn't listed. 0.9.1 refuses it, but
//! only the intent of a successor has one, and only the owner of the run's
//! shard reads that kind.

use std::collections::BTreeSet;

use super::{
    records,
    translate::{self, Before},
};
use crate::{StoredWorkerDeployment, WorkerComputeControllerRecord};

/// What happens when 0.9.1 reads a form.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    /// 0.9.1 can't decode the record.
    Refuses,
    /// 0.9.1 reads the record without this part and says nothing. Its next
    /// write of the record loses the part.
    Drops,
    /// 0.9.1 reads a value of its own in this place, chosen so that it does
    /// what 1.32 does or, where it can't, less. The exact value is in a section
    /// that it skips.
    Substitutes,
}

macro_rules! forms {
    ($($effect:ident { $($(#[$doc:meta])* $form:ident,)* })*) => {
        /// One thing that 1.32 stores and 0.9.1 can't take.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum Form { $($($(#[$doc])* $form,)*)* }

        impl Form {
            /// Every entry of the list.
            pub const ALL: &[Self] = &[$($(Self::$form,)*)*];

            /// What 0.9.1 does with it.
            #[must_use]
            pub fn effect(self) -> Effect {
                match self { $($(Self::$form => Effect::$effect,)*)* }
            }
        }
    };
}

forms! {
    Refuses {
        /// Version 2 of the namespace document. A repository writes it only
        /// once the upgrade is finished.
        NamespaceVersion2,
        /// Payload metadata that isn't UTF-8, in a version's metadata or its
        /// compute configuration.
        DeploymentBinaryMetadata,
    }
    Substitutes {
        /// Payload metadata that isn't UTF-8, anywhere in the state (section
        /// 22). 0.9.1 reads the text that it makes itself of such a value.
        StateBinaryMetadata,
        /// The same in the memo of a projection entry, which ends with that
        /// section.
        ProjectionBinaryMetadata,
        /// The same in the memo of a visibility row.
        VisibilityBinaryMetadata,
        /// A buffered event of a kind that 0.9.1 doesn't have (section 25).
        /// 0.9.1 reads the same event as it does in history.
        BufferedNewEvent,
        /// A one-time versioning override of the run (section 20). 0.9.1 reads
        /// a pin to its target.
        StateOneTimeOverride,
        /// A pinned override of the run whose behaviour 1.32 doesn't recognise
        /// (section 20). 0.9.1 reads a pin to the version that the run is on, or
        /// no override where it is on none.
        StateUnrecognisedOverride,
        /// A failure cause kept by number, in the last workflow task problem
        /// (section 21). 0.9.1 reads the cause that it records itself for one
        /// without a name.
        StateReportedCause,
        /// A one-time override in an options event that is held back (section
        /// 23).
        BufferedOneTimeOverride,
        /// An unrecognised pinned override in such an event (section 23).
        BufferedUnrecognisedOverride,
        /// An activity of a run without a deployment that isn't routed to its
        /// own build (section 24). 1.32 stores an empty build for one that
        /// follows its run, and routes it to the run's legacy build or to
        /// unversioned workers. 0.9.1 reads the build in the activity's row.
        StateActivityFollowsRun,

        // The exact values of an event stand in section 27, behind the events
        // of its batch.
        /// A cancelled Nexus operation with its failure. 0.9.1 reads one that
        /// failed, so that a workflow which it replays gets the same error.
        HistoryNexusCancelFailure,
        /// An update that completed with an outcome that is set but empty. 0.9.1
        /// reads a result without payloads.
        HistoryEmptyUpdateOutcome,
        /// Callbacks attached to updates. 0.9.1 records nothing in that case, and
        /// reads an options event that changes nothing.
        HistoryUpdateCallbacks,
        /// An options event with a one-time override. 0.9.1 reads a pin to its
        /// target.
        HistoryOptionsOneTimeOverride,
        /// An options event with an unrecognised pinned override. 0.9.1 reads a
        /// pin to the version that it names.
        HistoryOptionsUnrecognisedOverride,
        /// The same one-time override in a start or for the next run.
        HistoryStartOneTimeOverride,
        /// The same unrecognised override there.
        HistoryStartUnrecognisedOverride,
        /// A failure cause kept by number. 0.9.1 reads the cause that it records
        /// itself for one without a name.
        HistoryReportedCause,
        /// Payload metadata that isn't UTF-8, in what 0.9.1 reads of a batch.
        HistoryBinaryMetadata,
    }
    Drops {
        /// The request that paused an activity (section 9).
        StatePauseIds,
        /// Callbacks held for updates that wait for acceptance (section 10).
        StateHeldCallbacks,
        /// A Nexus operation's last attempt time or its stopped delivery
        /// (section 11).
        StateNexusAttempt,
        /// A transition to no version (section 12).
        StateUnversionedTransition,
        /// The target revisions of the run and of its started task (section
        /// 13).
        StateTargetRevisions,
        /// The deployment that last took an activity (section 14).
        StateActivityDeployments,
        /// The build and the redirect counter of the workflow task (section
        /// 15).
        StateWorkflowTaskBuild,
        /// Kept retry expirations of activities (section 16).
        StateRetryExpirations,
        /// A build that the run inherited (section 17).
        StateInheritedBuild,
        /// An activity's build assignment, deployment mark or offered build
        /// (section 17).
        StateActivityBuild,
        /// The list of children at close, which every close writes (section
        /// 18).
        StateChildrenAtClose,
        /// Every pending child but the oldest of its workflow ID (section 19).
        StateYoungerChild,
        /// The start that a child waits for, when it has a one-time override
        /// (section 20). 0.9.1 would start the child with any other.
        ChildSeedOneTimeOverride,
        /// The same with an unrecognised pinned override (section 20).
        ChildSeedUnrecognisedOverride,
        /// The legacy build that a run without a deployment is assigned to
        /// (section 24). 0.9.1 would send every activity without a build there.
        StateLegacyBuild,

        /// An execution or run limit of zero in a start, a child's start or a
        /// continue-as-new (section 26, behind the events of a batch). 0.9.1
        /// would take it for a limit that has passed.
        HistoryZeroLimit,

        // These stand in section 27.
        /// Event group markers.
        HistoryEventGroupMarkers,
        /// The summary and the details of a command.
        HistoryUserMetadata,
        /// The reason of a request to cancel another workflow.
        HistoryCancelReason,
        /// The deadline that a started run recorded
        /// (`WorkflowExecutionStartedV3`).
        HistoryStartedV3,
        /// That a signal or a cancel request is for children only.
        HistoryChildOnlyRequest,
        /// A versioning override for a new child.
        HistoryChildOverride,
        /// A command to inherit the build, by a child or by the next run.
        HistoryInheritBuild,
        /// The build that a started run inherited.
        HistoryInheritedBuild,
        /// The worker version stamp that a run started from.
        HistorySourceStamp,
        /// The worker version that took an activity.
        HistoryActivityWorkerVersion,
        /// That an activity was scheduled on the run's build.
        HistoryScheduledOnRunBuild,
        /// A workflow task start's target revision, worker version or redirect
        /// counter.
        HistoryTaskStartDetails,
        /// The target revisions that a new run was told of or declined.
        HistoryStartRevisions,
        /// The request of an accepted update, or that there was none, but for
        /// its arguments (`WorkflowExecutionUpdateAcceptedV2`).
        HistoryUpdateAccepted,
        /// The same of an admitted update (`WorkflowExecutionUpdateAdmittedV2`).
        HistoryUpdateAdmitted,
        /// The worker that completed an update
        /// (`WorkflowExecutionUpdateCompletedV3`).
        HistoryUpdateCompleted,

        /// The routing of a deployment's queues, in the suffix.
        DeploymentQueueRouting,
        /// The public conflict token of a deployment, in the suffix.
        DeploymentPublicToken,
        /// The last check of a controller's provider, in the suffix.
        ControllerProviderCheck,
    }
}

impl Form {
    /// The section behind a batch of history that holds what 0.9.1 doesn't read.
    #[must_use]
    pub fn history_section(self) -> Option<u32> {
        match self {
            Self::HistoryZeroLimit => Some(26),
            Self::HistoryEventGroupMarkers
            | Self::HistoryUserMetadata
            | Self::HistoryNexusCancelFailure
            | Self::HistoryCancelReason
            | Self::HistoryStartedV3
            | Self::HistoryChildOnlyRequest
            | Self::HistoryChildOverride
            | Self::HistoryInheritBuild
            | Self::HistoryInheritedBuild
            | Self::HistorySourceStamp
            | Self::HistoryActivityWorkerVersion
            | Self::HistoryScheduledOnRunBuild
            | Self::HistoryTaskStartDetails
            | Self::HistoryStartRevisions
            | Self::HistoryEmptyUpdateOutcome
            | Self::HistoryUpdateAccepted
            | Self::HistoryUpdateAdmitted
            | Self::HistoryUpdateCompleted
            | Self::HistoryUpdateCallbacks
            | Self::HistoryOptionsOneTimeOverride
            | Self::HistoryOptionsUnrecognisedOverride
            | Self::HistoryStartOneTimeOverride
            | Self::HistoryStartUnrecognisedOverride
            | Self::HistoryReportedCause
            | Self::HistoryBinaryMetadata => Some(27),
            _ => None,
        }
    }

    /// The section of the state extension that holds what 0.9.1 doesn't read.
    #[must_use]
    pub fn state_section(self) -> Option<u32> {
        match self {
            Self::StatePauseIds => Some(9),
            Self::StateHeldCallbacks => Some(10),
            Self::StateNexusAttempt => Some(11),
            Self::StateUnversionedTransition => Some(12),
            Self::StateTargetRevisions => Some(13),
            Self::StateActivityDeployments => Some(14),
            Self::StateWorkflowTaskBuild => Some(15),
            Self::StateRetryExpirations => Some(16),
            Self::StateInheritedBuild | Self::StateActivityBuild => Some(17),
            Self::StateChildrenAtClose => Some(18),
            Self::StateYoungerChild => Some(19),
            Self::StateOneTimeOverride
            | Self::StateUnrecognisedOverride
            | Self::ChildSeedOneTimeOverride
            | Self::ChildSeedUnrecognisedOverride => Some(20),
            Self::StateReportedCause => Some(21),
            Self::StateBinaryMetadata => Some(22),
            Self::BufferedOneTimeOverride | Self::BufferedUnrecognisedOverride => Some(23),
            Self::StateLegacyBuild | Self::StateActivityFollowsRun => Some(24),
            Self::BufferedNewEvent => Some(25),
            _ => None,
        }
    }
}

/// What 0.9.1 makes of one value of 1.32.
#[derive(Clone, Debug, PartialEq)]
pub struct Reading<T> {
    /// The forms that the value holds.
    pub forms: BTreeSet<Form>,
    /// The value without its [`Effect::Drops`] forms and with 0.9.1's own in the
    /// place of the [`Effect::Substitutes`] ones, or `None` where 0.9.1 has no
    /// such value.
    pub value: Option<T>,
}

impl<T> Reading<T> {
    /// Whether 0.9.1 refuses the record.
    #[must_use]
    pub fn is_refused(&self) -> bool {
        self.forms
            .iter()
            .any(|form| form.effect() == Effect::Refuses)
    }

    fn of<V: Before<Before = T>>(record: Record, value: &V) -> Self {
        let mut found = Found::new(record);
        let value = value.before(&mut found);
        Self {
            forms: found.forms,
            value,
        }
    }
}

/// The hot state of a run.
#[must_use]
pub fn of_workflow_state(state: &tokeira_kernel::WorkflowState) -> Reading<super::WorkflowState> {
    let mut found = Found::new(Record::State);
    found.run_version = state
        .versioning_info
        .as_ref()
        .and_then(|info| info.deployment_version.clone());
    let mut value = state.before(&mut found);
    translate::route_activities(state, value.as_mut(), &mut found);
    Reading {
        forms: found.forms,
        value,
    }
}

/// One batch of history.
#[must_use]
pub fn of_history_events(
    events: &Vec<tokeira_kernel::HistoryEvent>,
) -> Reading<Vec<super::HistoryEvent>> {
    Reading::of(Record::History, events)
}

/// A namespace in the current document version. 0.9.1 refuses the version, so
/// the content doesn't matter.
#[must_use]
pub fn of_namespace() -> Reading<records::NamespaceDocument> {
    Reading {
        forms: BTreeSet::from([Form::NamespaceVersion2]),
        value: None,
    }
}

/// A Worker Deployment.
#[must_use]
pub fn of_worker_deployment(
    deployment: &StoredWorkerDeployment,
) -> Reading<super::StoredWorkerDeployment> {
    Reading::of(Record::Deployment, deployment)
}

/// The controller of a version's compute.
#[must_use]
pub fn of_worker_compute_controller(
    controller: &WorkerComputeControllerRecord,
) -> Reading<super::WorkerComputeControllerRecord> {
    Reading::of(Record::Controller, controller)
}

/// The context of a projection entry.
#[must_use]
pub fn of_projection_context(
    context: &crate::ProjectionContext,
) -> Reading<super::ProjectionContext> {
    Reading::of(Record::Projection, context)
}

/// The memo of a visibility row.
#[must_use]
pub fn of_visibility_memo(memo: &tokeira_types::Memo) -> Reading<super::Memo> {
    Reading::of(Record::VisibilityMemo, memo)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Record {
    State,
    History,
    Deployment,
    Controller,
    Projection,
    VisibilityMemo,
}

/// The part of a state or a batch that the walk is in, where one value has a
/// form of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Part {
    /// Section 6 of a state.
    ChildSeed,
    /// An event that a state holds back.
    BufferedEvent,
    /// The override of an options event.
    OptionsEvent,
    /// The versioning of a start, or of a continue-as-new's next run.
    StartEvent,
}

/// The forms found so far, and where the walk is.
#[derive(Debug)]
pub(super) struct Found {
    record: Record,
    part: Option<Part>,
    /// The version that the run is on, which a substitute may need.
    run_version: Option<tokeira_kernel::WorkerDeploymentVersionRef>,
    forms: BTreeSet<Form>,
}

impl Found {
    fn new(record: Record) -> Self {
        Self {
            record,
            part: None,
            run_version: None,
            forms: BTreeSet::new(),
        }
    }

    /// Walk a part. An event stays a buffered one in its own parts.
    pub(super) fn within<T>(&mut self, part: Part, walk: impl FnOnce(&mut Self) -> T) -> T {
        let outer = self.part;
        if outer != Some(Part::BufferedEvent) {
            self.part = Some(part);
        }
        let walked = walk(self);
        self.part = outer;
        walked
    }

    /// Whether the walk is in an event that a state holds back.
    pub(super) fn event_waits(&self) -> bool {
        self.part == Some(Part::BufferedEvent)
    }

    /// Whether the record says somewhere what the exact bytes of metadata are.
    pub(super) fn has_exact_metadata(&self) -> bool {
        !matches!(self.record, Record::Deployment | Record::Controller)
    }

    /// The version that 0.9.1 reads for a pin to `named` with a behaviour that
    /// 1.32 doesn't recognise. In a state it is the one that the run is on,
    /// because 0.9.1 routes by it. In history it is the one that was named.
    pub(super) fn version_for(
        &self,
        named: &tokeira_kernel::WorkerDeploymentVersionRef,
    ) -> Option<tokeira_kernel::WorkerDeploymentVersionRef> {
        match self.record {
            Record::History => Some(named.clone()),
            _ => self.run_version.clone(),
        }
    }

    pub(super) fn note(&mut self, form: Form) {
        self.forms.insert(form);
    }

    pub(super) fn note_if(&mut self, holds: bool, form: Form) {
        if holds {
            self.note(form);
        }
    }

    /// A field that an event kind gained. History never writes it in the event,
    /// and stores it behind the batch when it `holds` something.
    ///
    /// # Panics
    ///
    /// Panics if the event waits in a state and is of a kind that the kernel
    /// never holds back. A state would write the field always and move whatever
    /// follows, so 0.9.1 couldn't read the run.
    pub(super) fn event_if(&mut self, holds: bool, form: Form) {
        let form = match (self.part, form) {
            (
                Some(Part::BufferedEvent),
                Form::HistoryActivityWorkerVersion
                | Form::HistoryNexusCancelFailure
                | Form::HistoryUpdateAdmitted
                | Form::HistoryUpdateCallbacks,
            ) => Form::BufferedNewEvent,
            (Some(Part::BufferedEvent), _) => {
                panic!("a buffered event of a kind that is never held back ({form:?})")
            }
            _ => form,
        };
        self.note_if(holds, form);
    }

    /// An event kind that 0.9.1 doesn't have.
    pub(super) fn event(&mut self, form: Form) {
        self.event_if(true, form);
    }

    /// A target revision in versioning information or on a started task. A
    /// child's start doesn't store any.
    pub(super) fn target_revision(&mut self, revision: i64) {
        match (self.record, self.part) {
            (Record::State, None) => self.note_if(revision != 0, Form::StateTargetRevisions),
            (Record::State, Some(Part::ChildSeed)) => {}
            _ => self.event_if(revision != 0, Form::HistoryStartRevisions),
        }
    }

    /// The transition goes to no version. Only section 12 stores that.
    pub(super) fn unversioned_transition(&mut self) {
        self.note_if(
            self.record == Record::State && self.part.is_none(),
            Form::StateUnversionedTransition,
        );
    }

    /// Something that 0.9.1 doesn't keep about a Nexus operation's attempts.
    pub(super) fn nexus_attempt(&mut self, holds: bool) {
        self.note_if(holds, Form::StateNexusAttempt);
    }

    pub(super) fn one_time_override(&mut self) {
        self.note(match (self.record, self.part) {
            (Record::State, None) => Form::StateOneTimeOverride,
            (Record::State, Some(Part::ChildSeed)) => Form::ChildSeedOneTimeOverride,
            (Record::State, _) => Form::BufferedOneTimeOverride,
            (_, Some(Part::StartEvent)) => Form::HistoryStartOneTimeOverride,
            _ => Form::HistoryOptionsOneTimeOverride,
        });
    }

    pub(super) fn unrecognised_override(&mut self) {
        self.note(match (self.record, self.part) {
            (Record::State, None) => Form::StateUnrecognisedOverride,
            (Record::State, Some(Part::ChildSeed)) => Form::ChildSeedUnrecognisedOverride,
            (Record::State, _) => Form::BufferedUnrecognisedOverride,
            (_, Some(Part::StartEvent)) => Form::HistoryStartUnrecognisedOverride,
            _ => Form::HistoryOptionsUnrecognisedOverride,
        });
    }

    pub(super) fn reported_cause(&mut self) {
        self.note(match self.record {
            Record::State => Form::StateReportedCause,
            _ => Form::HistoryReportedCause,
        });
    }

    pub(super) fn binary_metadata(&mut self) {
        self.note(match self.record {
            Record::State => Form::StateBinaryMetadata,
            Record::History => Form::HistoryBinaryMetadata,
            Record::Deployment | Record::Controller => Form::DeploymentBinaryMetadata,
            Record::Projection => Form::ProjectionBinaryMetadata,
            Record::VisibilityMemo => Form::VisibilityBinaryMetadata,
        });
    }
}
