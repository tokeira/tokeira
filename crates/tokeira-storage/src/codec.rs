//! Versioned blob envelopes and the history-size accounting shared by every store.
//!
//! Kernel values are persisted with postcard, which is positional: a field appended
//! to `WorkflowState` or to a `HistoryEventKind` variant leaves an older blob short,
//! and decoding it yields `DeserializeUnexpectedEnd` at best or a misread value at
//! worst. The two envelopes here put a 32-bit magic in front of the hot-state and
//! history-batch blobs so that any blob written before the envelope fails loudly
//! with [`BlobFormatError`] instead of decoding into something plausible
//! (continue-as-new-advice, Requirement 10). The magic values are chosen so that no
//! pre-envelope blob can match them: a bare `WorkflowState` starts with the run key's
//! 16-byte length prefix and a bare batch starts with its event count.
//!
//! # History batches
//!
//! TKHB and TKH2 use the frozen three-field event in `history_v2`. TKH3
//! carries a true activity `use_workflow_build_id`, a worker stamp or nonzero
//! redirect counter on either task start, nonzero routing revisions, command
//! annotations, child-only requests, external cancel reasons, Nexus cancellation
//! failures, child overrides, true build inheritance flags, versioned starts
//! with builds or source stamps, starts with a recorded execution deadline and
//! completed updates whose outcome is set but empty.
//! One such event selects TKH3 for the whole batch and at least version 9 for
//! snapshots containing it. An unlimited start keeps TKH2 and snapshot version
//! 8 unless another field requires a newer layout. Other batches keep their
//! TKH2 bytes and History Size.
//!
//! Expect TKH3 on most runs. The Go SDK defaults the flag on for same-queue
//! activities and reports a build even when versioning is off
//! (`internal/worker_version_sets.go:365-377` and
//! `internal/internal_task_pollers.go:1150-1154,1407-1411` in Go SDK v1.44.0).
//! There is no write gate. A previous release rejects the first TKH3 batch
//! it reads with [`BlobFormatError`], even on an unversioned workflow.
//!
//! Append event variants to both kind definitions in the same order. New
//! discriminants are self-identifying. Add positional fields to TKH3 until
//! it ships, extending `requires_v3` and the frozen fixtures together. Once
//! released, freeze that layout too before changing any field boundaries.
//!
//! # The state extension
//!
//! A hot-state blob may carry data that is not part of `WorkflowState`'s positional
//! layout in a *state extension* written after the state (activity-heartbeat-time,
//! Requirement 1):
//!
//! ```text
//! varint WORKFLOW_STATE_ENVELOPE_VERSION    the envelope
//! WorkflowState (postcard)                  shared run fields
//! [ bool, Option<BuildId>, ActivityBuilds ] TKW5/6: Nexus flag, inherited build, activity builds
//! [ Option<Vec<ChildAtClose>> ]             TKW6 only, including None for repeated live IDs
//! [ varint WORKFLOW_STATE_EXTENSION_MAGIC   absent when no section has data
//!   Vec<ExtensionSection { tag, payload }> ] each tag once, in ascending order
//! ```
//!
//! A release that knows a blob's envelope version decodes the state with
//! `postcard::from_bytes` or `take_from_bytes`, which leave the bytes after it, so a
//! release still reads a blob whose extension carries sections it doesn't know; it
//! drops their data when it rewrites the run. Tokeira 0.2.0 to 0.5.1 read the
//! extension that way. Invalid framing fails with [`StateExtensionError`]. The reader
//! skips unknown sections and discards unusable worker observations for Describe.
//!
//! - A section carries only data whose absence leaves a reader's behaviour as it was
//!   before that data existed. Anything else needs a new envelope version.
//! - A released tag's payload layout never changes; a different layout takes a new
//!   tag.
//! - A change to `WorkflowState`'s positional layout takes a new envelope version
//!   (activity-heartbeat-time, Requirement 1.11; continue-as-new-advice,
//!   Requirement 10).
//!
//! # The envelope versions
//!
//! TKW5 protects an inherited build, activity builds and Nexus attempt
//! data. TKW6 also protects repeated child IDs and the Describe copy.
//! A run with none of these uses TKW4. The flag requires section 11
//! exactly when Nexus start completion times or stopped deliveries are
//! present. Activity builds hold, for each activity that has any of them,
//! its assignment arm, whether a deployment worker started it and the build
//! its current attempt was offered on before the run's build moved, in
//! activity ID order and keyed by schedule event. An unversioned run has
//! none. All three envelopes protect
//! required activity-start receipts from older writers that would drop them. It also reads TKW3, TKWS and TKW2;
//! each released envelope version freezes its positional layout. TKW3 and TKW4 both interpret
//! an absent outbound section as empty prepared metadata. TKWS/TKW2 still mean
//! unknown outbound preparation and require the checked cutover before writing.
//! A legacy started activity without a receipt remains valid, but cannot replay an
//! unknown start request. Section 7 has its own frozen representation, independent
//! of the runtime's queue and receipt types.
//!
//! Section 12 ([`UNVERSIONED_TRANSITION_SECTION`]) marks a transition whose
//! target has no deployment. An earlier reader sees no transition and
//! drops the marker on rewrite. The next differing poll on a reader that
//! knows the marker can initiate the move again.
//!
//! Section 13 ([`TARGET_REVISIONS_SECTION`]) keeps a notification and a decline
//! ordered across restarts, along with the operand needed if a pending
//! start materializes later. A missing section means three zeros.
//! Section 14 ([`WORKER_OBSERVATIONS_SECTION`]) serves Describe only. It
//! holds an entry only for an activity a deployment worker has started, and
//! the reader applies just that last deployment version. It checks each
//! entry against the positional deployment flag and the copy of the
//! assignment against the activity builds, and discards the section on any
//! disagreement. Losing the section hides the last
//! deployment name and build in Describe until the next deployment start.
//! Nothing else reads it: history stamps of deferred starts, workflow task,
//! query and activity routing, completion authorization and fencing all
//! use the positional state, the activity builds and the start receipts.
//! A timeout or cancellation of a transient start therefore records the
//! same stamp with or without it, as v1.32.0 does from durable activity info
//! (service/history/workflow/mutable_state_impl.go:4303-4338,4455-4472 @ v1.32.0).
//! An activity's empty positional build requests compatibility. When the
//! run's build moves while an attempt of an activity scheduled without a
//! workflow assignment is in matching, its offered build keeps a
//! redelivered attempt on that build, or on unversioned workers when the run
//! had none, as a spooled task stays in its backlog
//! (service/matching/task_queue_partition_manager.go:889-950,952-973 @ v1.32.0).
//! Unversioned is an explicit variant, never an empty build. Both stores
//! check offers before a commit as well as on read.
//!
//! Section 15 ([`WORKFLOW_TASK_BUILD_SECTION`]) keeps the legacy build the
//! current workflow task last started on, and that start's redirect counter.
//! An earlier writer drops it on rewrite. A transient retry on the same build
//! then gets a Scheduled event of its own, a retry that moves from a build to
//! unversioned workers stays transient, and a Started event written at
//! completion records no redirect
//! (service/history/workflow/workflow_task_state_machine.go:113-118,664-683 @ v1.32.0).
//! Each effect touches only the workflow task in flight at the rollback, and
//! the history still replays: a retry that stays transient writes its
//! Scheduled and Started events at completion, as any transient retry does,
//! and reports its running attempt count instead of 1. A missing section
//! cannot mean "unknown" instead, because the writer omits it whenever the
//! build and counter are empty, as on every unversioned run.
//!
//! Section [`ACTIVITY_HEARTBEAT_SECTION`] holds each activity's last heartbeat time, and
//! section [`SIGNAL_COUNT_SECTION`] the run's signal count (signal-update-limits,
//! criterion 2.8). A reader without the count treats the run as having recorded no
//! signals, which is how every release before the count behaves.
//! Section [`USED_WORKER_DEPLOYMENT_VERSIONS_SECTION`] is a frozen postcard
//! `Vec<String>`: presence (including an empty vector) records accumulator readiness.
//! Section [`HISTORY_ADMITTED_UPDATES_SECTION`] holds the admitted updates a
//! WorkflowExecutionUpdateAdmitted event records. A reader without it treats the run
//! as holding none, which is how every release before the set behaves.
//! Section [`COMPLETED_UPDATES_SECTION`] holds the ids of the run's completed updates.
//! A reader without it can't tell a completed update from an unknown one, which is
//! how every release before the set behaves; this release's stores recover the ids
//! from history when they load an open run whose state lacks them (`update-refusals`).
//!
//! Section [`HELD_UPDATE_CALLBACKS_SECTION`] keeps repeat callers' callbacks
//! in arrival order while their update awaits acceptance. Older writers
//! discard the section on rewrite. An older reader cannot decode a buffered
//! or recorded [`tokeira_kernel::HistoryEventKind::WorkflowUpdateCallbacksAttached`].
//!
//! Section [`ACTIVITY_PAUSE_IDS_SECTION`] is a frozen postcard
//! `Vec<(String, String)>` of (activity id, pause request id) in activity-id
//! order. Only active pauses with nonempty ids contribute. A missing section
//! leaves every id empty. An older writer drops these ids on rewrite.
//!
//! Section [`ACTIVITY_RETRY_EXPIRATIONS_SECTION`] holds a frozen postcard
//! `Vec<(String, i64, Option<OffsetDateTime>)>` of activity id, schedule event
//! id and saved expiration, in activity-id order. Older readers skip the
//! section and derive the limit from current state, including after a rewrite.
//! A reader that recognizes corrupt retry data must refuse the run because
//! dropping it could change whether another attempt runs.
//!
//! [`history_batch_encoded_len`] is the one definition of a batch's persisted size.
//! The DSQL repository and the in-memory store both account the per-run History Size
//! with it, so the number a workflow task is told, the number `DescribeWorkflowExecution`
//! reports, and the visibility `HistorySizeBytes` attribute cannot drift apart
//! (Requirement 1.4).
//!
//! This module is deliberately outside the `dsql` feature: the in-memory store needs
//! the same envelopes and size function.

use std::collections::BTreeSet;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use time::OffsetDateTime;
use tokeira_kernel::{HistoryEvent, TimerState, WorkflowState, state::Priority};
use tokeira_types::{EventPrincipal, RunKey};

use crate::{BacklogPayload, ProjectionContext};

mod activity_receipts;
#[cfg(test)]
mod activity_start_tests;
#[cfg(test)]
pub(crate) mod child_tests;
mod history_v2;
pub(crate) use history_v2::Event as SnapshotEventV8;
#[cfg(test)]
mod outbound_tests;

use activity_receipts::validate_activity_receipts;

/// Envelope (`"TKW5"`) for a run with required Nexus attempt data, an
/// inherited build or activity builds. A TKW4 reader must refuse it: on
/// rewrite it would drop the section 11 requirement and resume a stopped
/// Nexus delivery, lose which assignment was inherited, and lose the builds
/// that transient history stamps and redelivered offers depend on.
const WORKFLOW_STATE_V5: u32 = 0x544B_5735;
// An older reader must refuse this before decoding the workflow-ID pairs
// into a map or discarding a closed parent's Describe rows on rewrite.
const WORKFLOW_STATE_V6: u32 = 0x544B_5736;

/// Default envelope (`"TKW4"`). Older writers must not drop required activity-start receipts.
pub const WORKFLOW_STATE_ENVELOPE_VERSION: u32 = 0x544B_5734;

/// Outbound-aware envelope (`"TKW3"`), with no activity-start receipts.
pub const PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION: u32 = 0x544B_5733;

/// Original envelope (`"TKWS"`), retained for explicit legacy reads.
pub const PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION: u32 = 0x544B_5753;

/// Pre-outbound envelope (`"TKW2"`), decoded as legacy until checked preparation.
pub const PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION: u32 = 0x544B_5732;

/// One event outside the frozen TKH2 layout selects `"TKH3"` for the
/// whole batch, including a child-only request or a nonempty cancel reason.
pub const HISTORY_BATCH_V3: u32 = 0x544B_4833;

/// Default envelope for batches that fit the frozen event layout (`"TKH2"`).
pub const HISTORY_BATCH_ENVELOPE_VERSION: u32 = 0x544B_4832;

/// History before required child reuse-policy persistence (`"TKHB"`).
pub const PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION: u32 = 0x544B_4842;

/// Magic that opens the state extension after a hot-state blob's state (`"TKWX"`).
pub const WORKFLOW_STATE_EXTENSION_MAGIC: u32 = 0x544B_5758;

/// State-extension tag of the section holding each activity's last heartbeat time.
pub const ACTIVITY_HEARTBEAT_SECTION: u32 = 1;

/// State-extension tag of the section holding the run's signal count, a postcard
/// `u64`. This layout is frozen. Written only when the count isn't zero, so a state
/// that has recorded no signal encodes as it did before the count existed.
pub const SIGNAL_COUNT_SECTION: u32 = 2;

/// Frozen postcard `Vec<String>` payload for the run's projection accumulator.
/// Presence distinguishes ready empty from legacy state needing load-time seeding.
pub const USED_WORKER_DEPLOYMENT_VERSIONS_SECTION: u32 = 3;

/// State-extension tag of the section holding the run's history-admitted updates,
/// a postcard `Vec<String>` of update ids in ascending order. This layout is frozen.
/// Written only when the run holds such an update, so any other state encodes as it
/// did before the set existed.
pub const HISTORY_ADMITTED_UPDATES_SECTION: u32 = 4;

/// State-extension tag of the section holding the ids of the run's completed
/// updates, a postcard `Vec<String>` in ascending order. This layout is frozen.
/// Written only when the run has completed an update, so any other state encodes as
/// it did before the set existed.
pub const COMPLETED_UPDATES_SECTION: u32 = 5;

/// Required outbound-state layout, protected by the new state envelope.
pub const OUTBOUND_STATE_SECTION: u32 = 6;

/// Required activity-start receipts, protected by the TKW4 state envelope.
pub const ACTIVITY_START_RECEIPTS_SECTION: u32 = 7;

/// Optional pending-task heartbeat origin. Frozen postcard payload:
/// `(logical sequence: u64, original schedule time: OffsetDateTime)`.
/// Older readers drop it; absence retains the pre-limit behavior.
pub const WORKFLOW_TASK_ORIGINAL_SCHEDULE_SECTION: u32 = 8;

/// Optional pause ownership, separate from the positional activity layout.
pub const ACTIVITY_PAUSE_IDS_SECTION: u32 = 9;

/// Optional postcard map keyed by update id. Values are ordered lists of
/// (update id, request id, encoded callbacks). Older readers skip this tag.
pub const HELD_UPDATE_CALLBACKS_SECTION: u32 = 10;

// A time vector followed, only for stopped deliveries, by a nonempty
// vector of (id, schedule). Keeping both in one required section makes
// a time-only decoder reject the extra bytes instead of dropping a stop.
// The schedule id prevents assigning a stale observation to a reused id.
const NEXUS_ATTEMPTS_SECTION: u32 = 11;

/// Empty payload. Named transitions retain their positional version.
pub const UNVERSIONED_TRANSITION_SECTION: u32 = 12;

/// Notification revisions for the last notification, the decline and the
/// pending start, in that order. Older writers may discard all three on
/// rewrite. The dispatch revision is stored independently.
pub const TARGET_REVISIONS_SECTION: u32 = 13;

/// Pending activities' deployment observations, for Describe only. Each
/// entry names an activity a deployment worker started, and the reader
/// applies just its last deployment version. The positional deployment
/// flag and assignment in the TKW5 activity builds stay authoritative.
pub const WORKER_OBSERVATIONS_SECTION: u32 = 14;

/// The current workflow task's legacy build and redirect counter, a frozen
/// postcard `(Option<String>, i64)`. Written only when either is set.
pub const WORKFLOW_TASK_BUILD_SECTION: u32 = 15;

/// Only activities whose original retry limit was saved need this section.
/// A saved absence prevents a later edit from introducing a limit.
pub const ACTIVITY_RETRY_EXPIRATIONS_SECTION: u32 = 16;

pub(crate) fn has_nexus_attempt_extension(state: &WorkflowState) -> bool {
    state
        .pending_nexus_operations
        .values()
        .any(|op| op.last_attempt_complete_time.is_some() || op.delivery_stopped)
}

/// A snapshot must protect exactly the revisions written in section 13.
/// An unstarted retry may still have a stale operand that is never stored.
pub(crate) fn target_revisions(state: &WorkflowState) -> Option<(i64, i64, i64)> {
    let (notified, declined) = state.versioning_info.as_ref().map_or((0, 0), |info| {
        (info.last_notified_revision, info.declined_revision)
    });
    let pending = state
        .pending_workflow_task
        .as_ref()
        .filter(|task| task.started_event_id.is_some())
        .map_or(0, |task| task.target_revision_number);
    let revisions = (notified, declined, pending);
    (revisions != (0, 0, 0)).then_some(revisions)
}

/// The envelope version a `workflow_hot.state_data` blob begins with, so
/// tests can show which layout a run selected.
///
/// # Panics
///
/// Panics if `bytes` does not begin with an envelope version.
#[cfg(any(test, feature = "test-support"))]
pub fn workflow_state_envelope(bytes: &[u8]) -> u32 {
    postcard::take_from_bytes::<u32>(bytes)
        .expect("workflow state envelope")
        .0
}

/// Retained sources are already encoded. Inspect just the envelope so a
/// snapshot cannot advertise compatibility to a reader that rejects them.
pub(crate) fn is_tkw5(bytes: &[u8]) -> bool {
    matches!(
        postcard::take_from_bytes::<u32>(bytes),
        Ok((WORKFLOW_STATE_V5, _))
    )
}

/// A retained source can require snapshot 10 even after its live run
/// disappears. Restore still validates the complete envelope before use.
pub(crate) fn is_tkw6(bytes: &[u8]) -> bool {
    matches!(
        postcard::take_from_bytes::<u32>(bytes),
        Ok((WORKFLOW_STATE_V6, _))
    )
}

fn has_repeated_child_id(state: &WorkflowState) -> bool {
    // The old key omitted namespace. Bound scratch space by the pending
    // count, retaining references only until we find the first collision.
    let mut ids = BTreeSet::new();
    state
        .children
        .values()
        .any(|child| !ids.insert(&child.child_workflow_id))
}

/// Both positional formats must protect exactly the same child data.
pub(crate) fn needs_tkw6(state: &WorkflowState) -> bool {
    state.closed_children_for_describe.is_some() || has_repeated_child_id(state)
}

/// Enforce the same key and close invariants in memory, where a commit
/// can bypass serialization, and in both positional readers.
pub(crate) fn validate_children(state: &WorkflowState) -> std::result::Result<(), &'static str> {
    if state
        .children
        .iter()
        .any(|(&id, child)| id <= 0 || id != child.initiated_event_id)
    {
        return Err("invalid child initiation key");
    }
    if let Some(rows) = &state.closed_children_for_describe
        && (state.is_open()
            || !state.children.is_empty()
            || rows.first().is_some_and(|row| row.initiated_event_id <= 0)
            || rows
                .windows(2)
                .any(|pair| pair[0].initiated_event_id >= pair[1].initiated_event_id))
    {
        return Err("invalid pending children at close");
    }
    Ok(())
}

fn has_activity_build(activity: &tokeira_kernel::ActivityState) -> bool {
    let worker = &activity.worker_versioning;
    worker.assignment.is_some() || worker.deployment_seen || worker.offered_build.is_some()
}

// The kernel records an offer only for an unstarted attempt of an activity
// scheduled without a workflow assignment, and a start or a fencing edit
// clears it in the same transition. Such an attempt is never on a
// workflow-arm activity: that assignment cannot move once a workflow task
// has completed (service/history/workflow/mutable_state_impl.go:3663-3669 @ v1.32.0).
// An empty build is refused because unversioned has its own marker.
fn validate_offer(
    activity: &tokeira_kernel::ActivityState,
) -> std::result::Result<(), &'static str> {
    let worker = &activity.worker_versioning;
    let Some(offered) = &worker.offered_build else {
        return Ok(());
    };
    if matches!(offered, tokeira_kernel::OfferedBuild::Build(build) if build.0.is_empty())
        || activity.started_at.is_some()
        || activity.started_event_id.is_some()
        || !activity.build_id.as_ref().is_some_and(|id| id.0.is_empty())
        || worker.assignment == Some(tokeira_kernel::ActivityBuildAssignment::Workflow)
    {
        return Err("offered build without a pending compatible attempt");
    }
    Ok(())
}

/// The same positional data selects TKW5 and snapshot version 9.
pub(crate) fn has_activity_builds(state: &WorkflowState) -> bool {
    state.activities.values().any(has_activity_build)
}

// One activity's history- and routing-relevant versioning. The layout is
// positional and frozen with TKW5 and snapshot version 9.
#[derive(Serialize, Deserialize)]
struct ActivityBuild {
    id: String,
    schedule: i64,
    assignment: Option<tokeira_kernel::ActivityBuildAssignment>,
    deployment_seen: bool,
    offered: Option<tokeira_kernel::OfferedBuild>,
}

/// Activity builds stored beside the positional run state in TKW5 and
/// snapshot version 9. Only activities with data appear, sorted by ID. The
/// schedule event distinguishes reuse of an ID, so an entry for an earlier
/// activity cannot stamp another activity's history or move its offer.
#[derive(Serialize, Deserialize)]
pub(crate) struct ActivityBuilds(Vec<ActivityBuild>);

impl ActivityBuilds {
    /// Capture only nondefault records in the run's deterministic map order.
    pub(crate) fn capture(state: &WorkflowState) -> Self {
        Self(
            state
                .activities
                .iter()
                .filter(|(_, activity)| has_activity_build(activity))
                .map(|(id, activity)| {
                    let worker = &activity.worker_versioning;
                    ActivityBuild {
                        id: id.clone(),
                        schedule: activity.schedule_event_id,
                        assignment: worker.assignment.clone(),
                        deployment_seen: worker.deployment_seen,
                        offered: worker.offered_build.clone(),
                    }
                })
                .collect(),
        )
    }

    /// Restore the builds before section 14 is checked against them. An
    /// error refuses the whole run: history stamps and routing depend on
    /// these fields, so they cannot be dropped like Describe observations.
    pub(crate) fn apply(self, state: &mut WorkflowState) -> std::result::Result<(), &'static str> {
        if !self.0.windows(2).all(|pair| pair[0].id < pair[1].id) {
            return Err("activity builds out of order or listed twice");
        }
        for entry in self.0 {
            let activity = state
                .activities
                .get_mut(&entry.id)
                .filter(|a| a.schedule_event_id == entry.schedule)
                .ok_or("activity build without its pending schedule")?;
            let worker = &mut activity.worker_versioning;
            worker.assignment = entry.assignment;
            worker.deployment_seen = entry.deployment_seen;
            worker.offered_build = entry.offered;
            if !has_activity_build(activity) {
                return Err("empty positional activity build");
            }
            validate_offer(activity)?;
        }
        Ok(())
    }
}

// Keep measurement and writing on the same positional layout. A run can
// need TKW5 just for inheritance, so the version alone no longer tells us
// whether losing section 11 would silently resume a stopped delivery.
struct HotState<'a>(&'a WorkflowState);

impl Serialize for HotState<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let state = self.0;
        let nexus = has_nexus_attempt_extension(state);
        if needs_tkw6(state) {
            (
                WORKFLOW_STATE_V6,
                state,
                nexus,
                &state.inherited_build_id,
                ActivityBuilds::capture(state),
                &state.closed_children_for_describe,
            )
                .serialize(serializer)
        } else if nexus || state.inherited_build_id.is_some() || has_activity_builds(state) {
            (
                WORKFLOW_STATE_V5,
                state,
                nexus,
                &state.inherited_build_id,
                ActivityBuilds::capture(state),
            )
                .serialize(serializer)
        } else {
            (WORKFLOW_STATE_ENVELOPE_VERSION, state).serialize(serializer)
        }
    }
}

/// Whether `state` lacks the ids of updates it has completed: an open run with
/// completions but an empty set. Each completion this release applies adds its id,
/// so only a state that an earlier release wrote, or rewrote and dropped the
/// section, gets here. The stores then recover the ids from the run's history, in
/// the read that loads the state, before the run takes a command. A closed run
/// needs none: no update message reaches it (`update-refusals` criterion 2.8).
pub(crate) fn completed_updates_missing(state: &WorkflowState) -> bool {
    state.is_open() && state.completed_update_count > 0 && state.completed_updates.is_empty()
}

/// One tagged section of an extension. The payload layout is fixed per tag.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ExtensionSection {
    pub(crate) tag: u32,
    pub(crate) payload: Vec<u8>,
}

/// One entry of the [`ACTIVITY_HEARTBEAT_SECTION`] payload, a `Vec` in activity-id
/// order. This layout is frozen.
#[derive(Serialize, Deserialize)]
struct ActivityHeartbeat {
    activity_id: String,
    last_heartbeat_at: OffsetDateTime,
}

/// Encode a persisted value with postcard.
///
/// Keep this generic helper small and boring: schema compatibility is enforced by
/// the typed wrappers around it, so call sites should name the domain payload they
/// are storing instead of invoking postcard directly.
pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    postcard::to_allocvec(value).map_err(Into::into)
}

/// Decode a persisted value with postcard.
///
/// Decode errors are intentionally surfaced as storage errors. A corrupt blob means
/// the repository cannot safely infer derived state from that row.
pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    postcard::from_bytes(bytes).map_err(Into::into)
}

/// Marker that opens a backlog row's payload envelope (`"TKBQ"`).
const BACKLOG_ENVELOPE_VERSION: u32 = 0x544B_4251;

#[derive(Serialize, Deserialize)]
struct BacklogEnvelope {
    version: u32,
    payload: BacklogPayload,
    priority: Option<Priority>,
}

/// Serialize the batch-aligned history-principal sidecar.
pub fn encode_history_principals(principals: &[Option<EventPrincipal>]) -> Result<Vec<u8>> {
    encode(&principals)
}

/// Deserialize the batch-aligned history-principal sidecar.
pub fn decode_history_principals(bytes: &[u8]) -> Result<Vec<Option<EventPrincipal>>> {
    decode(bytes)
}

/// Serialize timer metadata that is not already indexed in `timer_bucket`.
pub fn encode_timer_state(state: &TimerState) -> Result<Vec<u8>> {
    encode(state)
}

/// Deserialize one timer side-table row.
pub fn decode_timer_state(bytes: &[u8]) -> Result<TimerState> {
    decode(bytes)
}

/// Serialize backlog payload and public delivery metadata for the generic backlog table.
pub fn encode_backlog_payload(
    payload: &BacklogPayload,
    priority: Option<&Priority>,
) -> Result<Vec<u8>> {
    encode(&BacklogEnvelope {
        version: BACKLOG_ENVELOPE_VERSION,
        payload: payload.clone(),
        priority: priority.cloned(),
    })
}

/// Deserialize backlog payload and delivery metadata after a queue drain.
///
/// Before the schema baseline, rows contained a bare [`BacklogPayload`]. The
/// explicit envelope marker prevents an old enum discriminant from being
/// mistaken for the new shape, while the fallback keeps a real old byte fixture
/// readable with default Priority.
pub fn decode_backlog_payload(bytes: &[u8]) -> Result<(BacklogPayload, Option<Priority>)> {
    if let Ok(envelope) = decode::<BacklogEnvelope>(bytes)
        && envelope.version == BACKLOG_ENVELOPE_VERSION
    {
        return Ok((envelope.payload, envelope.priority));
    }
    decode(bytes).map(|payload| (payload, None))
}

/// The backlog payload as releases before `activity-inputs-from-history` laid it
/// out, with the activity's input where the retired field now is.
#[cfg(test)]
#[derive(Serialize)]
pub(crate) enum PreviousBacklogPayload {
    Workflow {
        logical_seq: tokeira_types::LogicalTaskSeq,
    },
    Activity {
        activity_id: String,
        input: tokeira_types::Payloads,
        schedule_event_id: i64,
        attempt: u32,
        dispatch_revision: i64,
        stamp: u64,
    },
}

/// What a release before `activity-inputs-from-history` wrote for a backlog entry:
/// the same envelope and version as this release writes.
#[cfg(test)]
pub(crate) fn encode_backlog_payload_as_previous_release(
    payload: PreviousBacklogPayload,
    priority: Option<&Priority>,
) -> Result<Vec<u8>> {
    encode(&(BACKLOG_ENVELOPE_VERSION, payload, priority))
}

/// Serialize projection delivery context for replayable projection records.
pub fn encode_projection_context(ctx: &ProjectionContext) -> Result<Vec<u8>> {
    encode(ctx)
}

/// Deserialize projection delivery context.
pub fn decode_projection_context(bytes: &[u8]) -> Result<ProjectionContext> {
    decode(bytes)
}

/// A hot-state or history blob whose leading version this build doesn't read.
///
/// The message is operator-facing. Such a blob comes from a newer release than
/// this one, such as a state read by a node after a downgrade, or from a release
/// older than the envelopes, whose state this release cannot read.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "{kind} blob for run {} has unsupported format version {observed:#x}; if a newer \
     Tokeira release wrote it, run that release, and if it was written before Tokeira \
     0.1.3, its hot state cannot be read: recreate the cluster",
    run_key.0
)]
pub struct BlobFormatError {
    /// Which persisted blob was read: `workflow_hot.state_data` or
    /// `history_batch.events_data`.
    pub kind: &'static str,
    /// The run whose blob was rejected.
    pub run_key: RunKey,
    /// The leading version actually found. A pre-envelope blob reports its first
    /// postcard varint, `0x10` for hot state and the event count for a batch.
    pub observed: u32,
}

/// A hot-state blob whose bytes after the state are not a well-formed state
/// extension.
///
/// Only Tokeira writes the extension, so this means a corrupt blob; the run's state
/// is not returned.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{kind} blob for run {} has a malformed extension: {defect}", run_key.0)]
pub struct StateExtensionError {
    /// Which persisted blob was read.
    pub kind: &'static str,
    /// The run whose blob was rejected.
    pub run_key: RunKey,
    /// What is wrong with the extension.
    pub defect: &'static str,
}

/// The persisted blob kind of `workflow_hot.state_data`, as errors name it.
const WORKFLOW_STATE_KIND: &str = "workflow_hot.state_data";

/// Every new close uses TKW6 because it keeps the Describe fields, even
/// for an empty list. Repeated active workflow IDs also require TKW6.
/// Otherwise preserve TKW4 or TKW5. The option precedes the extension
/// so dropping an unknown extension section cannot lose Describe rows.
pub fn encode_workflow_state(state: &WorkflowState) -> Result<Vec<u8>> {
    validate_outbound_state(state)?;
    validate_state_extension(state).map_err(|defect| StateExtensionError {
        kind: WORKFLOW_STATE_KIND,
        run_key: state.run_key,
        defect,
    })?;
    let mut bytes = encode(&HotState(state))?;
    bytes.extend(encode_state_extension(state)?);
    Ok(bytes)
}

/// What a release before `activity-inputs-from-history` wrote for `state`, whose
/// activities hold no input or header: the same bytes under the previous envelope
/// version.
#[cfg(test)]
pub(crate) fn encode_workflow_state_as_previous_release(state: &WorkflowState) -> Result<Vec<u8>> {
    let mut legacy = state.clone();
    legacy.outbound = None;
    legacy.activity_start_receipts.clear();
    let mut bytes = encode_enveloped(PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION, &legacy)?;
    bytes.extend(encode_state_extension(&legacy)?);
    Ok(bytes)
}

/// The size [`encode_workflow_state`] writes for `state`, measured without
/// encoding the state.
pub fn workflow_state_encoded_len(state: &WorkflowState) -> Result<usize> {
    validate_outbound_state(state)?;
    validate_state_extension(state).map_err(|defect| StateExtensionError {
        kind: WORKFLOW_STATE_KIND,
        run_key: state.run_key,
        defect,
    })?;
    let enveloped = postcard::experimental::serialized_size(&HotState(state))?;
    Ok(enveloped + encode_state_extension(state)?.len())
}

/// The measured state of `run-growth-limits` (criterion 2.9): the state's
/// encoded size less each activity's retired input and header fields, which
/// encode as one byte each. The input and header live only in history, as in
/// v1.31.0, so neither counts (`activity-inputs-from-history` criterion 2.8).
pub fn measured_state_len(encoded_state_len: usize, state: &WorkflowState) -> Result<usize> {
    Ok(encoded_state_len.saturating_sub(
        state
            .activities
            .len()
            .saturating_mul(RETIRED_ACTIVITY_FIELDS_LEN),
    ))
}

/// Bytes an activity's retired input and header fields take in an encoded state: an
/// empty payload list and an absent header, one byte each.
const RETIRED_ACTIVITY_FIELDS_LEN: usize = 2;

/// Deserialize the authoritative hot-state snapshot for one run.
///
/// Returns [`BlobFormatError`] for a blob without the envelope and
/// [`StateExtensionError`] for invalid framing or authoritative state.
/// Invalid activity observations do not prevent the run from loading.
pub fn decode_workflow_state(run_key: RunKey, bytes: &[u8]) -> Result<WorkflowState> {
    let payload = envelope_payload(
        WORKFLOW_STATE_KIND,
        &[
            WORKFLOW_STATE_V6,
            WORKFLOW_STATE_V5,
            WORKFLOW_STATE_ENVELOPE_VERSION,
            PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION,
            PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION,
            PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION,
        ],
        run_key,
        bytes,
    )?;
    let (mut state, extension) = postcard::take_from_bytes::<WorkflowState>(payload)?;
    let (version, _) = postcard::take_from_bytes::<u32>(bytes)?;
    let (requires_nexus, extension) = if matches!(version, WORKFLOW_STATE_V5 | WORKFLOW_STATE_V6) {
        let ((nexus, inherited, builds), tail) =
            postcard::take_from_bytes::<(bool, Option<tokeira_types::BuildId>, ActivityBuilds)>(
                extension,
            )?;
        builds
            .apply(&mut state)
            .map_err(|defect| StateExtensionError {
                kind: WORKFLOW_STATE_KIND,
                run_key,
                defect,
            })?;
        // A writer selects TKW5 only for one of these, so a TKW5 run with
        // none of them, or with an empty inherited ID, is not one it wrote.
        if (version == WORKFLOW_STATE_V5
            && !nexus
            && inherited.is_none()
            && !has_activity_builds(&state))
            || inherited.as_ref().is_some_and(|id| id.0.is_empty())
        {
            return Err(StateExtensionError {
                kind: WORKFLOW_STATE_KIND,
                run_key,
                defect: "invalid TKW5 routing or Nexus data",
            }
            .into());
        }
        state.inherited_build_id = inherited;
        (nexus, tail)
    } else {
        (false, extension)
    };
    let extension = if version == WORKFLOW_STATE_V6 {
        let (rows, tail) = postcard::take_from_bytes(extension)?;
        state.closed_children_for_describe = rows;
        tail
    } else {
        extension
    };
    validate_children(&state).map_err(|defect| StateExtensionError {
        kind: WORKFLOW_STATE_KIND,
        run_key,
        defect,
    })?;
    if needs_tkw6(&state) != (version == WORKFLOW_STATE_V6) {
        return Err(StateExtensionError {
            kind: WORKFLOW_STATE_KIND,
            run_key,
            defect: "child data and workflow envelope disagree",
        }
        .into());
    }
    if !extension.is_empty() {
        apply_state_extension(&mut state, extension).map_err(|defect| StateExtensionError {
            kind: WORKFLOW_STATE_KIND,
            run_key,
            defect,
        })?;
    }
    if matches!(
        version,
        WORKFLOW_STATE_V6
            | WORKFLOW_STATE_V5
            | WORKFLOW_STATE_ENVELOPE_VERSION
            | PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION
    ) {
        // The new envelope itself distinguishes an empty prepared state from
        // missing legacy metadata. Nonempty selections always require section 6.
        state.outbound.get_or_insert_with(Default::default);
        validate_outbound_state(&state)?;
    }
    if requires_nexus != has_nexus_attempt_extension(&state) {
        return Err(StateExtensionError {
            kind: WORKFLOW_STATE_KIND,
            run_key,
            defect: "Nexus attempt extension and TKW5 flag disagree",
        }
        .into());
    }
    if !matches!(
        version,
        WORKFLOW_STATE_ENVELOPE_VERSION | WORKFLOW_STATE_V5 | WORKFLOW_STATE_V6
    ) && !state.activity_start_receipts.is_empty()
    {
        return Err(StateExtensionError {
            kind: WORKFLOW_STATE_KIND,
            run_key,
            defect: "activity-start receipts require the TKW4 envelope",
        }
        .into());
    }
    Ok(state)
}

fn validate_outbound_state(state: &WorkflowState) -> Result<()> {
    let defect = match &state.outbound {
        None => Some("missing required outbound state section"),
        Some(outbound) if outbound.version != tokeira_kernel::OUTBOUND_STATE_VERSION => {
            Some("unsupported required outbound state version")
        }
        Some(_) => None,
    };
    if let Some(defect) = defect {
        return Err(StateExtensionError {
            kind: WORKFLOW_STATE_KIND,
            run_key: state.run_key,
            defect,
        }
        .into());
    }
    Ok(())
}

/// Both storage backends must refuse an inconsistent extension before a
/// transition becomes visible, including when the in-memory store skips encoding.
pub(crate) fn validate_state_extension(
    state: &WorkflowState,
) -> std::result::Result<(), &'static str> {
    validate_children(state)?;
    if state
        .inherited_build_id
        .as_ref()
        .is_some_and(|id| id.0.is_empty())
    {
        return Err("empty inherited build in run state");
    }
    validate_activity_receipts(state)?;
    // A commit that would leave an offer the decoder refuses must fail
    // here, or a durable store could write a run it can no longer read.
    for activity in state.activities.values() {
        validate_offer(activity)?;
    }
    for (id, requests) in &state.held_update_callbacks {
        if !state.admitted_updates.contains(id) {
            return Err("held callbacks without an admitted update");
        }
        validate_held_requests(id, requests)?;
    }
    validate_workflow_task_build(state)
}

/// The rules section 15 must meet, checked by the reader and before every
/// commit so that no store writes a run it cannot read back.
fn validate_workflow_task_build(state: &WorkflowState) -> std::result::Result<(), &'static str> {
    // Unversioned is no build rather than an empty one, and only a started
    // task carries a counter: the next start sets its own.
    if state
        .workflow_task_build
        .as_ref()
        .is_some_and(|build| build.0.is_empty())
        || state.workflow_task_redirect_counter < 0
        || (state.workflow_task_redirect_counter != 0
            && !state
                .pending_workflow_task
                .as_ref()
                .is_some_and(|task| task.started_event_id.is_some()))
    {
        return Err("invalid workflow task build");
    }
    Ok(())
}

fn validate_held_requests(
    id: &str,
    requests: &[tokeira_kernel::WorkflowUpdateOptionsUpdate],
) -> std::result::Result<(), &'static str> {
    let mut ids = BTreeSet::new();
    if requests.is_empty()
        || requests.iter().any(|r| {
            r.update_id != id
                || r.attached_request_id.is_empty()
                || r.attached_completion_callbacks.is_empty()
                || !ids.insert(&r.attached_request_id)
        })
    {
        return Err("invalid held update callbacks");
    }
    Ok(())
}

/// The state extension for `state`, or no bytes when no section has data.
pub(crate) fn encode_state_extension(state: &WorkflowState) -> postcard::Result<Vec<u8>> {
    // `activities` is a `BTreeMap`, so entries come out in activity-id order.
    let heartbeats = state
        .activities
        .iter()
        .filter_map(|(activity_id, activity)| {
            activity
                .last_heartbeat_at
                .map(|last_heartbeat_at| ActivityHeartbeat {
                    activity_id: activity_id.clone(),
                    last_heartbeat_at,
                })
        })
        .collect::<Vec<_>>();
    // Sections go in ascending tag order, each at most once.
    let mut sections = Vec::new();
    if !heartbeats.is_empty() {
        sections.push(ExtensionSection {
            tag: ACTIVITY_HEARTBEAT_SECTION,
            payload: postcard::to_allocvec(&heartbeats)?,
        });
    }
    if state.signal_count != 0 {
        sections.push(ExtensionSection {
            tag: SIGNAL_COUNT_SECTION,
            payload: postcard::to_allocvec(&state.signal_count)?,
        });
    }
    if let Some(versions) = &state.used_worker_deployment_versions {
        sections.push(ExtensionSection {
            tag: USED_WORKER_DEPLOYMENT_VERSIONS_SECTION,
            payload: postcard::to_allocvec(versions)?,
        });
    }
    if !state.history_admitted_updates.is_empty() {
        // A `BTreeSet` iterates in ascending order, the payload's frozen order.
        let update_ids = state.history_admitted_updates.iter().collect::<Vec<_>>();
        sections.push(ExtensionSection {
            tag: HISTORY_ADMITTED_UPDATES_SECTION,
            payload: postcard::to_allocvec(&update_ids)?,
        });
    }
    if !state.completed_updates.is_empty() {
        let update_ids = state.completed_updates.iter().collect::<Vec<_>>();
        sections.push(ExtensionSection {
            tag: COMPLETED_UPDATES_SECTION,
            payload: postcard::to_allocvec(&update_ids)?,
        });
    }
    if let Some(outbound) = &state.outbound
        && !outbound.is_empty()
    {
        sections.push(ExtensionSection {
            tag: OUTBOUND_STATE_SECTION,
            payload: postcard::to_allocvec(outbound)?,
        });
    }
    if !state.activity_start_receipts.is_empty() {
        sections.push(ExtensionSection {
            tag: ACTIVITY_START_RECEIPTS_SECTION,
            payload: activity_receipts::encode(state)?,
        });
    }
    if let Some(pending) = &state.pending_workflow_task
        && let Some(original) = pending.original_scheduled_at
    {
        sections.push(ExtensionSection {
            tag: WORKFLOW_TASK_ORIGINAL_SCHEDULE_SECTION,
            payload: postcard::to_allocvec(&(pending.logical_seq.0, original))?,
        });
    }
    let pauses: Vec<_> = state
        .activities
        .iter()
        .filter(|(_, activity)| {
            activity.pause_info.is_some() && !activity.pause_request_id.is_empty()
        })
        .map(|(id, activity)| (id, &activity.pause_request_id))
        .collect();
    if !pauses.is_empty() {
        sections.push(ExtensionSection {
            tag: ACTIVITY_PAUSE_IDS_SECTION,
            payload: postcard::to_allocvec(&pauses)?,
        });
    }
    if !state.held_update_callbacks.is_empty() {
        sections.push(ExtensionSection {
            tag: HELD_UPDATE_CALLBACKS_SECTION,
            payload: postcard::to_allocvec(&state.held_update_callbacks)?,
        });
    }
    let times: Vec<_> = state
        .pending_nexus_operations
        .iter()
        .filter_map(|(id, op)| {
            op.last_attempt_complete_time
                .map(|at| (id, op.scheduled_event_id, at))
        })
        .collect();
    let stops: Vec<_> = state
        .pending_nexus_operations
        .iter()
        .filter(|(_, op)| op.delivery_stopped)
        .map(|(id, op)| (id, op.scheduled_event_id))
        .collect();
    if !times.is_empty() || !stops.is_empty() {
        let payload = if stops.is_empty() {
            postcard::to_allocvec(&times)?
        } else {
            postcard::to_allocvec(&(times, stops))?
        };
        sections.push(ExtensionSection {
            tag: NEXUS_ATTEMPTS_SECTION,
            payload,
        });
    }
    if state.versioning_info.as_ref().is_some_and(|info| {
        info.version_transition == Some(tokeira_kernel::VersionTarget::Unversioned)
    }) {
        sections.push(ExtensionSection {
            tag: UNVERSIONED_TRANSITION_SECTION,
            payload: Vec::new(),
        });
    }
    if let Some(revisions) = target_revisions(state) {
        sections.push(ExtensionSection {
            tag: TARGET_REVISIONS_SECTION,
            payload: postcard::to_allocvec(&revisions)?,
        });
    }
    // Only a deployment start leaves anything for Describe here. The
    // activity builds carry everything else, so an activity without a
    // deployment writes no entry. An activity ID can be reused. Tie each
    // observation to its schedule so restoration cannot attach a former
    // worker to the new activity. The assignment copy keeps the entry's
    // frozen layout and lets the reader detect an entry from another image.
    let workers: Vec<_> = state
        .activities
        .iter()
        .filter(|(_, activity)| activity.worker_versioning.last_deployment.is_some())
        .map(|(id, activity)| (id, activity.schedule_event_id, &activity.worker_versioning))
        .collect();
    if !workers.is_empty() {
        sections.push(ExtensionSection {
            tag: WORKER_OBSERVATIONS_SECTION,
            payload: postcard::to_allocvec(&workers)?,
        });
    }
    if state.workflow_task_build.is_some() || state.workflow_task_redirect_counter != 0 {
        let build = state
            .workflow_task_build
            .as_ref()
            .map(|build| build.0.as_str());
        sections.push(ExtensionSection {
            tag: WORKFLOW_TASK_BUILD_SECTION,
            payload: postcard::to_allocvec(&(build, state.workflow_task_redirect_counter))?,
        });
    }
    let expirations: Vec<_> = state
        .activities
        .iter()
        .filter_map(|(id, activity)| {
            activity
                .kept_retry_expiration
                .map(|expiration| (id, activity.schedule_event_id, expiration))
        })
        .collect();
    if !expirations.is_empty() {
        sections.push(ExtensionSection {
            tag: ACTIVITY_RETRY_EXPIRATIONS_SECTION,
            payload: postcard::to_allocvec(&expirations)?,
        });
    }
    encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &sections)
}

/// Apply a state extension to the state decoded from the same blob or run.
///
/// On error the caller must discard `state`. A defect confined to the
/// worker observations affects only the deployment shown by Describe.
pub(crate) fn apply_state_extension(
    state: &mut WorkflowState,
    bytes: &[u8],
) -> std::result::Result<(), &'static str> {
    for section in decode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, bytes)? {
        if section.tag == USED_WORKER_DEPLOYMENT_VERSIONS_SECTION {
            state.used_worker_deployment_versions = Some(
                decode_exact::<Vec<String>>(&section.payload)
                    .ok_or("undecodable used-deployment-versions section")?,
            );
            continue;
        }
        match section.tag {
            ACTIVITY_HEARTBEAT_SECTION => apply_heartbeat_section(state, &section.payload)?,
            SIGNAL_COUNT_SECTION => {
                state.signal_count = decode_exact::<u64>(&section.payload)
                    .ok_or("undecodable signal count section")?;
            }
            HISTORY_ADMITTED_UPDATES_SECTION => {
                apply_history_admitted_updates_section(state, &section.payload)?;
            }
            HELD_UPDATE_CALLBACKS_SECTION => {
                // Decode the ordered map as pairs so duplicate keys cannot
                // silently replace an earlier list of callers.
                let holds = decode_exact::<
                    Vec<(String, Vec<tokeira_kernel::WorkflowUpdateOptionsUpdate>)>,
                >(&section.payload)
                .ok_or("undecodable held update callbacks section")?;
                if !holds.windows(2).all(|pair| pair[0].0 < pair[1].0) {
                    return Err("held update ids out of order or listed twice");
                }
                for (id, requests) in &holds {
                    validate_held_requests(id, requests)?;
                }
                // As for history-admitted ids, stale metadata cannot revive
                // an update or prevent loading the rest of the run.
                state.held_update_callbacks = holds
                    .into_iter()
                    .filter(|(id, _)| state.admitted_updates.contains(id))
                    .collect();
            }
            COMPLETED_UPDATES_SECTION => {
                let update_ids = decode_exact::<Vec<String>>(&section.payload)
                    .ok_or("undecodable completed updates section")?;
                if !update_ids.windows(2).all(|pair| pair[0] < pair[1]) {
                    return Err("completed updates out of order or listed twice");
                }
                state.completed_updates = update_ids.into_iter().collect();
            }
            OUTBOUND_STATE_SECTION => {
                let outbound = decode_exact::<tokeira_kernel::OutboundState>(&section.payload)
                    .ok_or("undecodable required outbound state section")?;
                if outbound.version != tokeira_kernel::OUTBOUND_STATE_VERSION {
                    return Err("unsupported required outbound state version");
                }
                state.outbound = Some(outbound);
            }
            ACTIVITY_START_RECEIPTS_SECTION => {
                activity_receipts::apply(state, &section.payload)?;
            }
            WORKFLOW_TASK_ORIGINAL_SCHEDULE_SECTION => {
                let (sequence, original) = decode_exact::<(u64, OffsetDateTime)>(&section.payload)
                    .ok_or("undecodable workflow task original schedule section")?;
                let pending = state
                    .pending_workflow_task
                    .as_mut()
                    .ok_or("workflow task original schedule section has no pending task")?;
                if pending.logical_seq.0 != sequence {
                    return Err(
                        "workflow task original schedule section has a different task sequence",
                    );
                }
                pending.original_scheduled_at = Some(original);
            }
            ACTIVITY_PAUSE_IDS_SECTION => {
                let pauses = decode_exact::<Vec<(String, String)>>(&section.payload)
                    .ok_or("undecodable activity pause ids")?;
                if !pauses.windows(2).all(|pair| pair[0].0 < pair[1].0) {
                    return Err("activity pause ids out of order or listed twice");
                }
                for (id, request_id) in pauses {
                    let activity = state
                        .activities
                        .get_mut(&id)
                        .filter(|a| a.pause_info.is_some() && !request_id.is_empty())
                        .ok_or("activity pause id without a matching pause")?;
                    activity.pause_request_id = request_id;
                }
            }
            ACTIVITY_RETRY_EXPIRATIONS_SECTION => {
                let entries =
                    decode_exact::<Vec<(String, i64, Option<OffsetDateTime>)>>(&section.payload)
                        .ok_or("undecodable activity retry expirations")?;
                if entries.is_empty() || !entries.windows(2).all(|pair| pair[0].0 < pair[1].0) {
                    return Err("empty, unordered or duplicate activity retry expirations");
                }
                for (id, schedule, expiration) in entries {
                    // An activity id may be reused after completion. Only the
                    // same scheduled event can own this retry window.
                    let activity = state
                        .activities
                        .get_mut(&id)
                        .filter(|activity| activity.schedule_event_id == schedule)
                        .ok_or("activity retry expiration without its pending schedule")?;
                    activity.kept_retry_expiration = Some(expiration);
                }
            }
            NEXUS_ATTEMPTS_SECTION => {
                let (times, tail) =
                    postcard::take_from_bytes::<Vec<(String, i64, OffsetDateTime)>>(
                        &section.payload,
                    )
                    .map_err(|_| "undecodable Nexus attempt times")?;
                if (times.is_empty() && tail.is_empty())
                    || !times.windows(2).all(|pair| pair[0].0 < pair[1].0)
                {
                    return Err("empty, unordered or duplicate Nexus attempt times");
                }
                for (id, scheduled, at) in times {
                    let op = state
                        .pending_nexus_operations
                        .get_mut(&id)
                        .filter(|op| op.scheduled_event_id == scheduled)
                        .ok_or("Nexus attempt time without its pending schedule")?;
                    op.last_attempt_complete_time = Some(at);
                }
                if !tail.is_empty() {
                    let stops = decode_exact::<Vec<(String, i64)>>(tail)
                        .ok_or("undecodable Nexus delivery stops")?;
                    if stops.is_empty() || !stops.windows(2).all(|pair| pair[0].0 < pair[1].0) {
                        return Err("empty, unordered or duplicate Nexus delivery stops");
                    }
                    for (id, scheduled) in stops {
                        let op = state
                            .pending_nexus_operations
                            .get_mut(&id)
                            .filter(|op| op.scheduled_event_id == scheduled)
                            .ok_or("Nexus delivery stop without its pending schedule")?;
                        op.delivery_stopped = true;
                    }
                }
            }
            UNVERSIONED_TRANSITION_SECTION => {
                let info = state
                    .versioning_info
                    .as_mut()
                    .ok_or("unversioned transition without versioning info")?;
                // A named target and the marker would disagree about where
                // work may start. Reject the snapshot before routing from it.
                if !section.payload.is_empty() || info.version_transition.is_some() {
                    return Err("invalid unversioned transition marker");
                }
                info.version_transition = Some(tokeira_kernel::VersionTarget::Unversioned);
            }
            TARGET_REVISIONS_SECTION => {
                let (notified, declined, pending) =
                    decode_exact::<(i64, i64, i64)>(&section.payload)
                        .ok_or("undecodable target revisions")?;
                if notified < 0 || declined < 0 || pending < -1 {
                    return Err("invalid target revision");
                }
                if notified != 0 || declined != 0 {
                    let info = state
                        .versioning_info
                        .as_mut()
                        .ok_or("target revisions without versioning info")?;
                    if (notified != 0 && info.last_notified_target_version.is_none())
                        || (declined != 0 && info.declined_target_version_upgrade.is_none())
                    {
                        return Err("target revision without its target");
                    }
                    info.last_notified_revision = notified;
                    info.declined_revision = declined;
                }
                if pending != 0 {
                    let task = state
                        .pending_workflow_task
                        .as_mut()
                        .filter(|task| task.started_event_id.is_some())
                        .ok_or("target revision without a started task")?;
                    task.target_revision_number = pending;
                }
            }
            WORKER_OBSERVATIONS_SECTION => {
                // The enclosing frame isolates these bytes. A stale schedule
                // must neither misidentify a worker nor block the run.
                if let Err(defect) = apply_worker_observations(state, &section.payload) {
                    crate::metrics::record_worker_observations_dropped();
                    tracing::warn!(
                        run_key = %state.run_key.0,
                        run_id = %state.run_id.0,
                        defect,
                        "discarded activity deployment observations for Describe. History and routing remain intact"
                    );
                }
            }
            WORKFLOW_TASK_BUILD_SECTION => {
                let (build, counter) = decode_exact::<(Option<String>, i64)>(&section.payload)
                    .ok_or("undecodable workflow task build")?;
                // The writer omits an empty section.
                if build.is_none() && counter == 0 {
                    return Err("invalid workflow task build");
                }
                state.workflow_task_build = build.map(tokeira_types::BuildId);
                state.workflow_task_redirect_counter = counter;
                validate_workflow_task_build(state)?;
            }
            // A later release's section: its data is safe to drop by rule.
            _ => {}
        }
    }
    Ok(())
}

fn apply_worker_observations(
    state: &mut WorkflowState,
    payload: &[u8],
) -> std::result::Result<(), &'static str> {
    let workers =
        decode_exact::<Vec<(String, i64, tokeira_kernel::state::ActivityVersioning)>>(payload)
            .ok_or("undecodable worker observations")?;
    if !workers.windows(2).all(|pair| pair[0].0 < pair[1].0) {
        return Err("activity workers out of order or listed twice");
    }
    // A reused activity ID can match by name while referring to a later
    // schedule. An entry without a deployment, a deployment the positional
    // flag never saw or a disagreeing assignment means the section belongs
    // to another image of the run.
    for (id, schedule, observation) in &workers {
        let activity = state
            .activities
            .get(id)
            .filter(|activity| activity.schedule_event_id == *schedule)
            .ok_or("activity worker without its pending schedule")?;
        if observation.last_deployment.is_none()
            || !activity.worker_versioning.deployment_seen
            || activity.worker_versioning.assignment != observation.assignment
        {
            return Err("activity observation disagrees with positional build data");
        }
    }
    // Only Describe reads the deployment. The assignment is already
    // restored from the activity builds.
    for (id, _, versioning) in workers {
        state
            .activities
            .get_mut(&id)
            .expect("validated pending schedule")
            .worker_versioning
            .last_deployment = versioning.last_deployment;
    }
    Ok(())
}

/// Apply the [`HISTORY_ADMITTED_UPDATES_SECTION`] payload to the state it belongs to.
fn apply_history_admitted_updates_section(
    state: &mut WorkflowState,
    payload: &[u8],
) -> std::result::Result<(), &'static str> {
    let update_ids = decode_exact::<Vec<String>>(payload)
        .ok_or("undecodable history-admitted updates section")?;
    if !update_ids.windows(2).all(|pair| pair[0] < pair[1]) {
        return Err("history-admitted updates out of order or listed twice");
    }
    // An id the state doesn't hold as admitted is skipped; the writer never
    // lists one, since every transition keeps the set within the admitted ids.
    state.history_admitted_updates = update_ids
        .into_iter()
        .filter(|update_id| state.admitted_updates.contains(update_id))
        .collect();
    Ok(())
}

/// Apply the [`ACTIVITY_HEARTBEAT_SECTION`] payload to the state it belongs to.
fn apply_heartbeat_section(
    state: &mut WorkflowState,
    payload: &[u8],
) -> std::result::Result<(), &'static str> {
    let heartbeats =
        decode_exact::<Vec<ActivityHeartbeat>>(payload).ok_or("undecodable heartbeat section")?;
    let mut listed = BTreeSet::new();
    if !heartbeats
        .iter()
        .all(|heartbeat| listed.insert(heartbeat.activity_id.as_str()))
    {
        return Err("activity listed twice in the heartbeat section");
    }
    for heartbeat in heartbeats {
        // An activity the state does not hold is skipped; the writer never
        // lists one, and dropping it is safe.
        if let Some(activity) = state.activities.get_mut(&heartbeat.activity_id) {
            activity.last_heartbeat_at = Some(heartbeat.last_heartbeat_at);
        }
    }
    Ok(())
}

/// `magic` followed by `sections`, or no bytes when there are no sections.
pub(crate) fn encode_extension(
    magic: u32,
    sections: &[ExtensionSection],
) -> postcard::Result<Vec<u8>> {
    if sections.is_empty() {
        return Ok(Vec::new());
    }
    postcard::to_allocvec(&(magic, sections))
}

/// Split extension bytes into their sections, checking the framing: the magic,
/// a decodable section sequence that consumes every byte, and no repeated tag.
pub(crate) fn decode_extension(
    magic: u32,
    bytes: &[u8],
) -> std::result::Result<Vec<ExtensionSection>, &'static str> {
    let (found, rest) =
        postcard::take_from_bytes::<u32>(bytes).map_err(|_| "truncated extension magic")?;
    if found != magic {
        return Err("unknown extension magic");
    }
    let (sections, rest) = postcard::take_from_bytes::<Vec<ExtensionSection>>(rest)
        .map_err(|_| "undecodable extension sections")?;
    if !rest.is_empty() {
        return Err("bytes after the extension sections");
    }
    let mut tags = BTreeSet::new();
    if !sections.iter().all(|section| tags.insert(section.tag)) {
        return Err("repeated extension section tag");
    }
    Ok(sections)
}

/// A stored document whose first byte names a layout that this release doesn't know. A
/// newer release wrote it, so it is whole, and only a node of that release can read it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "a stored document has layout {found}, written by a newer release; this one reads up to layout {known}"
)]
pub struct NewerLayoutError {
    /// The document's layout.
    pub found: u8,
    /// The newest layout this release reads.
    pub known: u8,
}

/// Encode a document that starts with the number of its layout.
pub(crate) fn encode_document<T: Serialize>(layout: u8, value: &T) -> Result<Vec<u8>> {
    let mut bytes = vec![layout];
    bytes.extend(postcard::to_allocvec(value)?);
    Ok(bytes)
}

/// Decode a document that [`encode_document`] wrote with `layout`, the newest one that the
/// caller reads. If it reads an older one too, it looks for that number first.
pub(crate) fn decode_document<T: DeserializeOwned>(layout: u8, bytes: &[u8]) -> Result<T> {
    match bytes.split_first() {
        Some((found, document)) if *found == layout => {
            decode_exact(document).context("a stored document is not readable")
        }
        Some((&found, _)) if found > layout => Err(NewerLayoutError {
            found,
            known: layout,
        }
        .into()),
        Some((found, _)) => bail!("a stored document has layout {found}, which no release wrote"),
        None => bail!("a stored document is empty"),
    }
}

/// Decode a value that must consume `bytes` exactly.
pub(crate) fn decode_exact<T: DeserializeOwned>(bytes: &[u8]) -> Option<T> {
    match postcard::take_from_bytes::<T>(bytes) {
        Ok((value, [])) => Some(value),
        _ => None,
    }
}

/// Serialize one committed history batch.
///
/// Batches are encoded as a vector because DSQL row limits and transaction shape are
/// controlled by the commit path, not by individual event rows.
pub fn encode_history_events(events: &[HistoryEvent]) -> Result<Vec<u8>> {
    if events.iter().any(requires_v3) {
        encode_enveloped(HISTORY_BATCH_V3, &events)
    } else {
        encode_enveloped(HISTORY_BATCH_ENVELOPE_VERSION, &history_v2::Batch(events))
    }
}

/// Snapshot 8 embeds the same frozen events as TKH2. Both writers must
/// switch layouts before discarding any field needed for replay.
pub(crate) fn requires_v3(event: &HistoryEvent) -> bool {
    !event.event_group_markers.is_empty()
        || event.user_metadata.is_some()
        || matches!(
            event.kind,
            tokeira_kernel::HistoryEventKind::NexusOperationCanceledWithFailure { .. }
                | tokeira_kernel::HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason { .. }
                | tokeira_kernel::HistoryEventKind::WorkflowExecutionStartedV3 { .. }
        )
        || event.kind.child_workflow_only()
        || event.kind.child_versioning_override().is_some()
        || event.kind.inherit_build_id()
        // Replay ignores an empty ID, but TKH2 would lose its presence.
        || matches!(
            event.kind,
            tokeira_kernel::HistoryEventKind::WorkflowExecutionStartedV2 {
                inherited_build_id: Some(_), ..
            }
        )
        || event.kind.source_version_stamp().is_some()
        || match &event.kind {
            tokeira_kernel::HistoryEventKind::ActivityTaskStartedWithVersion { .. } => true,
            tokeira_kernel::HistoryEventKind::ActivityTaskScheduled {
                use_workflow_build_id,
                ..
            } => *use_workflow_build_id,
            tokeira_kernel::HistoryEventKind::WorkflowTaskStarted {
                target_revision_number,
                worker_version,
                build_id_redirect_counter,
                ..
            } => {
                *target_revision_number != 0
                    || worker_version.is_some()
                    || *build_id_redirect_counter != 0
            }
            tokeira_kernel::HistoryEventKind::WorkflowExecutionStarted {
                versioning_info, ..
            }
            | tokeira_kernel::HistoryEventKind::WorkflowExecutionStartedV2 {
                versioning_info,
                ..
            }
            | tokeira_kernel::HistoryEventKind::WorkflowExecutionContinuedAsNew {
                successor_versioning_info: versioning_info,
                ..
            } => versioning_info.as_ref().is_some_and(|info| {
                info.last_notified_revision != 0 || info.declined_revision != 0
            }),
            // The frozen events hold the live outcome type, whose first two
            // variants are all that a TKH2 reader knows. Inside TKH2 a third
            // would be an unknown variant in a layout that reader accepts.
            tokeira_kernel::HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
                outcome, ..
            }
            | tokeira_kernel::HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                outcome, ..
            } => matches!(outcome, tokeira_kernel::UpdateEventOutcome::Empty),
            _ => false,
        }
}

/// Deserialize a committed history batch.
///
/// Returns [`BlobFormatError`] for a blob without the envelope.
pub fn decode_history_events(run_key: RunKey, bytes: &[u8]) -> Result<Vec<HistoryEvent>> {
    let payload = envelope_payload(
        "history_batch.events_data",
        &[
            HISTORY_BATCH_V3,
            HISTORY_BATCH_ENVELOPE_VERSION,
            PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION,
        ],
        run_key,
        bytes,
    )?;
    let (version, _) = postcard::take_from_bytes::<u32>(bytes)?;
    if version == HISTORY_BATCH_V3 {
        decode(payload)
    } else {
        history_v2::decode(payload)
    }
}

// A late annotation or revision changes the size of earlier starts, even
// ones with zero revisions. Keep both sizes until the split so each new
// batch can select its own envelope without rescanning.
#[derive(Clone, Copy)]
struct EventBytes {
    v2: Option<usize>,
    v3: usize,
}

impl EventBytes {
    fn measure(event: &HistoryEvent) -> Result<Self> {
        Ok(Self {
            v2: (!requires_v3(event))
                .then(|| {
                    postcard::experimental::serialized_size(&history_v2::EventRef::from(event))
                })
                .transpose()?,
            v3: postcard::experimental::serialized_size(event)?,
        })
    }

    fn append(self, event: Self) -> Self {
        Self {
            v2: self.v2.zip(event.v2).map(|(a, b)| a + b),
            v3: self.v3 + event.v3,
        }
    }

    fn enveloped_len(self) -> usize {
        match self.v2 {
            Some(len) => varint_len(u64::from(HISTORY_BATCH_ENVELOPE_VERSION)) + len,
            None => varint_len(u64::from(HISTORY_BATCH_V3)) + self.v3,
        }
    }
}

/// Cut a reset's copied history into batches: consecutive ranges of `events`
/// whose encoded events, and encoded principals, each stay within `max_bytes`,
/// unless a range holds a single event (`bounded-bulk-writes`).
///
/// Both stores cut with this function, so they write the same batches and seed
/// the same History Size. Sizes are exact without encoding each candidate batch:
/// postcard writes a sequence as its length followed by its items, so a batch's
/// size is its envelope and length prefix plus the sizes of its events.
pub fn reset_history_batches(
    events: &[HistoryEvent],
    principals: &[Option<EventPrincipal>],
    max_bytes: usize,
) -> Result<Vec<std::ops::Range<usize>>> {
    anyhow::ensure!(
        events.len() == principals.len(),
        "history/principal sidecar length mismatch: {} events, {} principals",
        events.len(),
        principals.len()
    );
    let mut batches = Vec::new();
    let mut start = 0;
    let mut event_bytes = EventBytes { v2: Some(0), v3: 0 };
    let mut principal_bytes = 0usize;
    for (index, (event, principal)) in events.iter().zip(principals).enumerate() {
        let event_len = EventBytes::measure(event)?;
        let candidate = event_bytes.append(event_len);
        let principal_len = postcard::experimental::serialized_size(principal)?;
        let count = varint_len((index - start + 1) as u64);
        let over = count + candidate.enveloped_len() > max_bytes
            || count + principal_bytes + principal_len > max_bytes;
        if over && index > start {
            batches.push(start..index);
            start = index;
            event_bytes = event_len;
            principal_bytes = 0;
        } else {
            event_bytes = candidate;
        }
        principal_bytes += principal_len;
    }
    if start < events.len() {
        batches.push(start..events.len());
    }
    Ok(batches)
}

/// Fail unless a reset's copied history runs from event 1 without a gap.
///
/// A purge of the base removes its history in pages, first events first, so a
/// read that overlaps one could otherwise copy a prefix with its start missing
/// (`bounded-bulk-writes`).
pub fn ensure_contiguous_prefix(base_run_key: RunKey, events: &[HistoryEvent]) -> Result<()> {
    for (index, event) in events.iter().enumerate() {
        let expected = i64::try_from(index).unwrap_or(i64::MAX).saturating_add(1);
        anyhow::ensure!(
            event.event_id == expected,
            "history of {base_run_key:?} is not contiguous: event {} where {expected} was expected",
            event.event_id
        );
    }
    Ok(())
}

/// Bytes postcard's varint takes for `value`: seven bits a byte, at least one.
fn varint_len(value: u64) -> usize {
    (u64::BITS - value.leading_zeros()).max(1).div_ceil(7) as usize
}

/// Encoded size of one history batch as the stores persist it, envelope included.
///
/// Both stores add this number to the run's History Size in the commit that writes
/// the batch, so the statistic has exactly one definition
/// (`ExecutionStats.HistorySize` in `mutable_state_impl.go:6610-6616 @ v1.31.0` is
/// likewise the store's own encoded size).
pub fn history_batch_encoded_len(events: &[HistoryEvent]) -> Result<i64> {
    let encoded = encode_history_events(events)?;
    Ok(i64::try_from(encoded.len()).unwrap_or(i64::MAX))
}

fn encode_enveloped<T: Serialize>(version: u32, payload: &T) -> Result<Vec<u8>> {
    // A `(version, payload)` pair encodes as the version varint followed by the
    // payload bytes, which is exactly what `envelope_payload` peels apart.
    encode(&(version, payload))
}

/// The bytes after a blob's envelope version, once the version is one of `accepted`.
fn envelope_payload<'a>(
    kind: &'static str,
    accepted: &[u32],
    run_key: RunKey,
    bytes: &'a [u8],
) -> Result<&'a [u8]> {
    // The version is checked before the payload is touched, so a pre-envelope blob
    // is rejected on its first varint and never partially decoded.
    let observed = postcard::take_from_bytes::<u32>(bytes).ok();
    match observed {
        Some((found, rest)) if accepted.contains(&found) => Ok(rest),
        Some((found, _)) => Err(BlobFormatError {
            kind,
            run_key,
            observed: found,
        }
        .into()),
        None => Err(BlobFormatError {
            kind,
            run_key,
            observed: 0,
        }
        .into()),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use metrics::with_local_recorder;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use proptest::prelude::*;
    use time::{Duration, OffsetDateTime};
    use tokeira_kernel::{
        ActivityPauseInfo, ActivityState, BasicKernel, Command, CompletionWorkflowTaskStart,
        ContinueAsNewAdvicePolicy, EventGroupMarker, FieldChange, HistoryEventKind, Kernel,
        LoadedRun, PendingWorkflowTask, Priority, SignalRequest, StartWorkflowTaskRequest,
        TimerState, Transition, UserMetadata, VersionTarget, VersioningBehavior,
        WorkerDeploymentVersionRef, WorkflowTaskFailedCause, WorkflowTaskFailedRequest,
        WorkflowTaskProblem, WorkflowTaskType, WorkflowVersioningInfo,
    };
    use tokeira_types::{
        BuildId, DeploymentId, ExecutionStatus, Headers, LogicalTaskSeq, Memo, NamespaceId,
        Payload, Payloads, RequestContext, RetryPolicy, RunId, SearchAttributes, TaskQueueName,
        TransitionSeq, WorkerIdentity, WorkflowId, WorkflowType,
    };
    use uuid::Uuid;

    use super::*;
    use crate::{
        InMemoryStore, RunRepository, WriteFence,
        memory::{
            projection_accumulator_tests::applied, successor_tests::start_request,
            used_deployment_versions_tests::completion,
        },
    };

    fn run_key() -> RunKey {
        RunKey(Uuid::from_u128(7))
    }

    fn events(count: usize) -> Vec<HistoryEvent> {
        (1..=count)
            .map(|event_id| HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: event_id as i64,
                happened_at: OffsetDateTime::UNIX_EPOCH,
                kind: HistoryEventKind::WorkflowTaskScheduled {
                    logical_seq: tokeira_types::LogicalTaskSeq(event_id as u64),
                    task_queue: tokeira_types::TaskQueueName(format!("queue-{event_id}")),
                    workflow_task_timeout: time::Duration::seconds(10),
                    attempt: 1,
                },
            })
            .collect()
    }

    pub(super) fn child_format_nexus() -> tokeira_kernel::PendingNexusOperation {
        tokeira_kernel::PendingNexusOperation {
            delivery_stopped: false,
            operation_id: "op".into(),
            scheduled_event_id: 7,
            endpoint: "e".into(),
            service: "s".into(),
            operation: "n".into(),
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            scheduled_at: at(0),
            started: false,
            started_at: None,
            attempt: 1,
            last_attempt_complete_time: Some(at(0)),
            last_attempt_failure: None,
            next_attempt_at: Some(at(850_000_000)),
            operation_token: String::new(),
            input: Default::default(),
            cancellation: None,
        }
    }

    #[test]
    fn frozen_nexus_attempt_times_require_a_new_envelope_only_while_present() {
        let mut state = layout_state();
        let mut operation = child_format_nexus();
        operation.last_attempt_complete_time = None;
        state
            .pending_nexus_operations
            .insert("op".into(), operation);
        let old = encode_workflow_state(&state).unwrap();
        assert_eq!(decode_workflow_state(run_key(), &old).unwrap(), state);
        state
            .pending_nexus_operations
            .get_mut("op")
            .unwrap()
            .last_attempt_complete_time = Some(at(0));
        let new = encode_workflow_state(&state).unwrap();
        assert_eq!(workflow_state_encoded_len(&state).unwrap(), new.len());
        assert_eq!(decode_workflow_state(run_key(), &new).unwrap(), state);
        assert!(
            envelope_payload(
                WORKFLOW_STATE_KIND,
                &[WORKFLOW_STATE_ENVELOPE_VERSION],
                run_key(),
                &new
            )
            .is_err()
        );
        let mut wrong = new.clone();
        wrong[0] = old[0];
        assert!(decode_workflow_state(run_key(), &wrong).is_err());
        assert!(decode_workflow_state(run_key(), &new[..old.len()]).is_err());
        let mut wrong_schedule = state.clone();
        wrong_schedule
            .pending_nexus_operations
            .get_mut("op")
            .unwrap()
            .scheduled_event_id += 1;
        let extension_start = old.len() + 3; // Nexus flag, absent inheritance and empty activity builds
        assert!(apply_state_extension(&mut wrong_schedule, &new[extension_start..]).is_err());
        const POSITIONAL: &str = concat!(
            "aeada2051000000000000000000000000000000007100000000000000000000000000000000b08776f726b666c6f",
            "77100000000000000000000000000000000c0277660571756575650000000000040e00000102010104ce1fbe0216",
            "0d1400000000010601ce1fbe02160d1480cab5ee010000000100000000000000000601000000000001000001a038",
            "0001901c0014000001000000000000000000000000010a61637469766974792d610a61637469766974792d610d61",
            "637469766974792d747970650a0e61637469766974792d7175657565010a6465706c6f796d656e7401056275696c",
            "640000030102000000000000000040017800050105466174616c01d80400013c0001f00100011400ce1fbe02160d",
            "140000000001ce1fbe02160d160000000001ce1fbe02160d1700000000010e01076661696c7572650108656e636f",
            "64696e670a6a736f6e2f706c61696e000108776f726b65722d610108776f726b65722d6201010870726f67726573",
            "730108656e636f64696e670a6a736f6e2f706c61696e000101ce1fbe02160d1800000000086f70657261746f720b",
            "6d61696e74656e616e6365010472756c6509010101040674656e616e740000c03f01ce1fbe02160d150000000001",
            "0774696d65722d610774696d65722d610cce1fbe02160e1400000000000000000001026f70026f700e0165017301",
            "6e000000ce1fbe02160d14000000000000010001ce1fbe02160d1480f1a795030000000000000000000000ce1fbe",
            "02160d140000000000000000000000",
        );
        let frozen_old = unhex(&format!("b4{POSITIONAL}"));
        let frozen_new = unhex(&format!(
            "b5{POSITIONAL}010000d8aeada205010b1001026f700ece1fbe02160d1400000000"
        ));
        assert_eq!(old, frozen_old);
        assert_eq!(new, frozen_new);
        assert_eq!(
            decode_workflow_state(run_key(), &frozen_new).unwrap(),
            state
        );
        state
            .pending_nexus_operations
            .get_mut("op")
            .unwrap()
            .last_attempt_complete_time = None;
        assert_eq!(
            decode_workflow_state(run_key(), &frozen_old).unwrap(),
            state
        );
        assert_eq!(encode_workflow_state(&state).unwrap(), frozen_old);

        state
            .pending_nexus_operations
            .get_mut("op")
            .unwrap()
            .delivery_stopped = true;
        let stopped = unhex(&format!("b5{POSITIONAL}010000d8aeada205010b060001026f700e"));
        assert_eq!(encode_workflow_state(&state).unwrap(), stopped);
        assert_eq!(workflow_state_encoded_len(&state).unwrap(), stopped.len());
        assert_eq!(decode_workflow_state(run_key(), &stopped).unwrap(), state);
        assert!(apply_state_extension(&mut wrong_schedule, &stopped[extension_start..]).is_err());
        let mut wrong_version = stopped.clone();
        wrong_version[0] = old[0];
        assert!(decode_workflow_state(run_key(), &wrong_version).is_err());
        state
            .pending_nexus_operations
            .get_mut("op")
            .unwrap()
            .last_attempt_complete_time = Some(at(0));
        let both = unhex(&format!(
            "b5{POSITIONAL}010000d8aeada205010b1501026f700ece1fbe02160d140000000001026f700e"
        ));
        assert_eq!(encode_workflow_state(&state).unwrap(), both);
        assert_eq!(decode_workflow_state(run_key(), &both).unwrap(), state);
        let mut inherited = state.clone();
        inherited.inherited_build_id = Some(BuildId("b".into()));
        let protected = encode_workflow_state(&inherited).unwrap();
        assert_eq!(
            decode_workflow_state(run_key(), &protected).unwrap(),
            inherited
        );
        let missing_nexus = encode(&HotState(&inherited)).unwrap();
        assert!(decode_workflow_state(run_key(), &missing_nexus).is_err());
        let mut unexpected_nexus = encode(&(
            WORKFLOW_STATE_V5,
            &inherited,
            false,
            &inherited.inherited_build_id,
            0u8,
        ))
        .unwrap();
        unexpected_nexus.extend(encode_state_extension(&inherited).unwrap());
        let error = decode_workflow_state(run_key(), &unexpected_nexus).unwrap_err();
        assert_eq!(
            error.downcast_ref::<StateExtensionError>().unwrap().defect,
            "Nexus attempt extension and TKW5 flag disagree"
        );
        let mut held = state.clone();
        held.admitted_updates.insert("u".into());
        held.held_update_callbacks.insert(
            "u".into(),
            vec![tokeira_kernel::WorkflowUpdateOptionsUpdate {
                update_id: "u".into(),
                attached_request_id: "r".into(),
                attached_completion_callbacks: vec![vec![0, 255], vec![]],
            }],
        );
        // A pending move inserts the empty marker (0c00) between Nexus
        // attempts and the revision tuple without changing either payload.
        for (revision, moving, count, suffix) in [
            (0, false, "02", ""),
            (-1, false, "03", "0d03000001"),
            (-1, true, "04", "0c000d03000001"),
        ] {
            let mut held = held.clone();
            if moving {
                held.versioning_info = Some(WorkflowVersioningInfo {
                    behavior: VersioningBehavior::AutoUpgrade,
                    deployment_version: Some(version("v1")),
                    version_transition: Some(VersionTarget::Unversioned),
                    ..Default::default()
                });
            }
            let mut frozen =
                postcard::to_allocvec(&(WORKFLOW_STATE_V5, &held, true, None::<BuildId>, 0u8))
                    .unwrap();
            held.pending_workflow_task
                .as_mut()
                .unwrap()
                .target_revision_number = revision;
            frozen.extend(unhex(&format!(
                "d8aeada205{count}0a0d0101750101750172020200ff000b1501026f700ece1fbe02160d140000000001026f700e{suffix}"
            )));
            assert_eq!(decode_workflow_state(run_key(), &frozen).unwrap(), held);
            assert_eq!(encode_workflow_state(&held).unwrap(), frozen);
            assert_eq!(workflow_state_encoded_len(&held).unwrap(), frozen.len());
        }
        for tail in ["00", "01026f70", "02026f700e026f700e", "01026f700e00"] {
            let section = ExtensionSection {
                tag: NEXUS_ATTEMPTS_SECTION,
                payload: unhex(&format!("00{tail}")),
            };
            let extension = encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &[section]).unwrap();
            assert!(apply_state_extension(&mut state.clone(), &extension).is_err());
        }
    }

    #[test]
    fn frozen_nexus_canceled_history_retains_failure_and_legacy_layout() {
        let mut batch = events(1);
        batch[0].kind = HistoryEventKind::NexusOperationCanceled {
            operation_id: "op".into(),
            scheduled_event_id: 7,
            endpoint: "e".into(),
            service: "s".into(),
            operation: "n".into(),
            operation_token: String::new(),
        };
        let old = unhex("b290ada2050102e41e010000000000000029026f700e01650173016e00");
        assert_eq!(decode_history_events(run_key(), &old).unwrap(), batch);
        assert_eq!(encode_history_events(&batch).unwrap(), old);
        assert_eq!(history_batch_encoded_len(&batch).unwrap(), old.len() as i64);
        let legacy = batch[0].clone();
        batch[0].kind = HistoryEventKind::NexusOperationCanceledWithFailure {
            operation_id: "op".into(),
            scheduled_event_id: 7,
            failure: Payload::new(vec![1, 2, 3]),
        };
        let new = encode_history_events(&batch).unwrap();
        assert_eq!(decode_history_events(run_key(), &new).unwrap(), batch);
        assert_eq!(
            postcard::take_from_bytes::<u32>(&new).unwrap().0,
            HISTORY_BATCH_V3
        );
        assert!(
            envelope_payload(
                "history_batch.events_data",
                &[HISTORY_BATCH_ENVELOPE_VERSION],
                run_key(),
                &new
            )
            .is_err()
        );
        assert_eq!(
            new,
            unhex("b390ada2050102e41e010000000000000045026f700e0301020300000000")
        );

        batch[0].event_id = 2;
        batch.insert(0, legacy);
        let mixed = unhex(concat!(
            "b390ada20502",
            "02e41e010000000000000029026f700e01650173016e000000",
            "04e41e010000000000000045026f700e0301020300000000",
        ));
        assert_eq!(encode_history_events(&batch).unwrap(), mixed);
        assert_eq!(
            history_batch_encoded_len(&batch).unwrap(),
            mixed.len() as i64
        );
        assert_eq!(decode_history_events(run_key(), &mixed).unwrap(), batch);
        let cuts = reset_history_batches(&batch, &[None, None], mixed.len() - 1).unwrap();
        assert_eq!(cuts, [0..1, 1..2]);
        assert_eq!(encode_history_events(&batch[cuts[0].clone()]).unwrap(), old);
    }

    #[test]
    fn frozen_update_completion_batch() {
        let batch = vec![HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 8,
            happened_at: OffsetDateTime::UNIX_EPOCH,
            kind: HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                update_id: "u".into(),
                identity: "worker".into(),
                update_name: "set".into(),
                accepted_event_id: 7,
                outcome: tokeira_kernel::UpdateEventOutcome::Success(Payloads::default()),
            },
        }];
        // The last variant before update callback attachment, encoded with TKH2.
        let frozen = [
            178, 144, 173, 162, 5, 1, 16, 228, 30, 1, 0, 0, 0, 0, 0, 0, 0, 67, 1, 117, 6, 119, 111,
            114, 107, 101, 114, 3, 115, 101, 116, 14, 0, 0,
        ];
        assert_eq!(encode_history_events(&batch).unwrap(), frozen);
        assert_eq!(decode_history_events(run_key(), &frozen).unwrap(), batch);
    }

    /// Tokeira 0.9.1 reads an options event that names both options, for the two kinds of
    /// override that it has. The structs below are its layout of that event
    /// (crates/tokeira-kernel/src/event.rs and state.rs @ v0.9.1).
    #[test]
    fn release_0_9_1_reads_an_options_event_that_names_both_options() {
        #[derive(Debug, PartialEq, serde::Deserialize)]
        enum Change<T> {
            Unchanged,
            Set(T),
            Clear,
        }
        #[derive(Debug, PartialEq, serde::Deserialize)]
        enum Override {
            Pinned {
                deployment_name: String,
                build_id: String,
            },
            AutoUpgrade,
        }
        #[derive(Debug, PartialEq, serde::Deserialize)]
        struct OptionsEvent {
            event_id: i64,
            happened_at: OffsetDateTime,
            // The variant's place in the enum is the first thing that postcard writes of it.
            kind: u32,
            identity: String,
            versioning_override: Change<Override>,
            completion_callbacks: Change<Vec<()>>,
            attached_completion_callbacks: Vec<()>,
            attached_links: Vec<()>,
            attached_request_id: Option<String>,
            priority: Change<(i32, String, f32)>,
        }

        let priority = || Priority {
            priority_key: 2,
            fairness_key: "tenant".into(),
            fairness_weight: 1.5,
        };
        let pinned = tokeira_kernel::VersioningOverride::Pinned {
            version: WorkerDeploymentVersionRef {
                deployment_name: "d".into(),
                build_id: "b1".into(),
            },
        };
        for (written, read) in [
            (
                FieldChange::Set(pinned),
                Change::Set(Override::Pinned {
                    deployment_name: "d".into(),
                    build_id: "b1".into(),
                }),
            ),
            (
                FieldChange::Set(tokeira_kernel::VersioningOverride::AutoUpgrade),
                Change::Set(Override::AutoUpgrade),
            ),
            (FieldChange::Clear, Change::Clear),
            (FieldChange::Unchanged, Change::Unchanged),
        ] {
            let batch = [HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 5,
                happened_at: OffsetDateTime::UNIX_EPOCH,
                kind: HistoryEventKind::WorkflowExecutionOptionsUpdated {
                    identity: "client".into(),
                    versioning_override: written,
                    completion_callbacks: FieldChange::Unchanged,
                    attached_completion_callbacks: Vec::new(),
                    attached_links: Vec::new(),
                    attached_request_id: None,
                    priority: FieldChange::Set(priority()),
                },
            }];
            let bytes = encode_history_events(&batch).unwrap();
            let ((envelope, events), rest) =
                postcard::take_from_bytes::<(u32, Vec<OptionsEvent>)>(&bytes).unwrap();
            assert_eq!(envelope, 0x544B_4832, "the envelope that 0.9.1 knows");
            assert!(rest.is_empty());
            assert_eq!(
                events,
                [OptionsEvent {
                    event_id: 5,
                    happened_at: OffsetDateTime::UNIX_EPOCH,
                    kind: 49,
                    identity: "client".into(),
                    versioning_override: read,
                    completion_callbacks: Change::Unchanged,
                    attached_completion_callbacks: Vec::new(),
                    attached_links: Vec::new(),
                    attached_request_id: None,
                    priority: Change::Set((2, "tenant".into(), 1.5)),
                }]
            );
        }
    }

    #[test]
    fn frozen_empty_update_outcome_alone_selects_tkh3() {
        let batch = decode_history_events(
            run_key(),
            &unhex(concat!(
                "b390ada20501",
                "10e41e01000000000000004301750677",
                "6f726b6572037365740e020000",
            )),
        )
        .unwrap();
        assert_eq!(
            batch[0].kind,
            HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                update_id: "u".into(),
                identity: "worker".into(),
                update_name: "set".into(),
                accepted_event_id: 7,
                outcome: tokeira_kernel::UpdateEventOutcome::Empty,
            }
        );
        let bytes = encode_history_events(&batch).unwrap();
        assert_eq!(
            hex(&bytes),
            "b390ada2050110e41e010000000000000043017506776f726b6572037365740e020000"
        );
        assert_eq!(
            history_batch_encoded_len(&batch).unwrap(),
            bytes.len() as i64
        );
        // A release that knows only the earlier layouts refuses the batch by
        // its version, before it reads an outcome it has no variant for.
        let error = envelope_payload(
            "history_batch.events_data",
            &[
                HISTORY_BATCH_ENVELOPE_VERSION,
                PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION,
            ],
            run_key(),
            &bytes,
        )
        .unwrap_err();
        assert_eq!(
            error.downcast::<BlobFormatError>().unwrap().observed,
            HISTORY_BATCH_V3
        );

        let completed = |outcome| HistoryEvent {
            kind: HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
                update_id: "u".into(),
                update_name: "set".into(),
                accepted_event_id: 7,
                outcome,
            },
            ..batch[0].clone()
        };
        assert!(requires_v3(&completed(
            tokeira_kernel::UpdateEventOutcome::Empty
        )));
        for outcome in [
            tokeira_kernel::UpdateEventOutcome::Success(Payloads::default()),
            tokeira_kernel::UpdateEventOutcome::Failure(tokeira_types::Payload::new(vec![1])),
        ] {
            assert!(!requires_v3(&completed(outcome)));
        }
    }

    #[test]
    fn frozen_update_callback_bytes() {
        const OPTIONS: &str = "01750172020200ff00";
        const BATCH: &str = "b290ada2050110e41e0100000000000000440101750172020200ff00";
        const SECTION: &str = "0101750101750172020200ff00";
        const EXTENSION: &str = "d8aeada205010a0d0101750101750172020200ff00";
        let options = tokeira_kernel::WorkflowUpdateOptionsUpdate {
            update_id: "u".into(),
            attached_request_id: "r".into(),
            attached_completion_callbacks: vec![vec![0, 255], vec![]],
        };
        assert_eq!(hex(&encode(&options).unwrap()), OPTIONS);
        assert_eq!(decode_exact(&unhex(OPTIONS)), Some(options.clone()));
        let batch = vec![HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 8,
            happened_at: OffsetDateTime::UNIX_EPOCH,
            kind: HistoryEventKind::WorkflowUpdateCallbacksAttached {
                workflow_update_options: vec![options.clone()],
            },
        }];
        assert_eq!(hex(&encode_history_events(&batch).unwrap()), BATCH);
        assert_eq!(
            decode_history_events(run_key(), &unhex(BATCH)).unwrap(),
            batch
        );
        let mut state = layout_state();
        state.outbound = None;
        state.admitted_updates.insert("u".into());
        let mut restored = state.clone();
        state
            .held_update_callbacks
            .insert("u".into(), vec![options]);
        assert_eq!(hex(&encode(&state.held_update_callbacks).unwrap()), SECTION);
        assert_eq!(hex(&encode_state_extension(&state).unwrap()), EXTENSION);
        apply_state_extension(&mut restored, &unhex(EXTENSION)).unwrap();
        assert_eq!(restored, state);
    }

    #[test]
    fn held_update_callbacks_validate_writes_and_filter_stale_ids_on_read() {
        let mut state = layout_state();
        for id in ["live", "stale"] {
            state.admitted_updates.insert(id.into());
            state.held_update_callbacks.insert(
                id.into(),
                vec![tokeira_kernel::WorkflowUpdateOptionsUpdate {
                    update_id: id.into(),
                    attached_request_id: format!("request-{id}"),
                    attached_completion_callbacks: vec![vec![1]],
                }],
            );
        }
        let extension = encode_state_extension(&state).unwrap();
        state.admitted_updates.remove("stale");
        assert!(
            encode_workflow_state(&state)
                .unwrap_err()
                .to_string()
                .contains("without an admitted update")
        );
        assert!(workflow_state_encoded_len(&state).is_err());
        state.held_update_callbacks.clear();
        apply_state_extension(&mut state, &extension).unwrap();
        assert_eq!(state.held_update_callbacks.len(), 1);
        assert_eq!(
            state.held_update_callbacks["live"][0].attached_request_id,
            "request-live"
        );
        state.held_update_callbacks.get_mut("live").unwrap()[0]
            .attached_request_id
            .clear();
        assert!(encode_workflow_state(&state).is_err());
    }

    #[test]
    fn held_update_callbacks_use_only_the_extension_and_round_trip_in_order() {
        let mut state = layout_state();
        state.admitted_updates.insert("u".into());
        let before = encode_workflow_state(&state).unwrap();
        let entries: Vec<_> = ["second", "first"]
            .map(|id| tokeira_kernel::WorkflowUpdateOptionsUpdate {
                update_id: "u".into(),
                attached_request_id: id.into(),
                attached_completion_callbacks: vec![vec![0, 255], vec![]],
            })
            .into();
        state
            .held_update_callbacks
            .insert("u".into(), entries.clone());
        let stored = encode_workflow_state(&state).unwrap();
        assert_eq!(decode_workflow_state(run_key(), &stored).unwrap(), state);
        assert!(
            decode_workflow_state(run_key(), &before)
                .unwrap()
                .held_update_callbacks
                .is_empty()
        );
        let mut without = state.clone();
        without.held_update_callbacks.clear();
        assert_eq!(encode(&state).unwrap(), encode(&without).unwrap());
        assert_eq!(encode_workflow_state(&without).unwrap(), before);
        let events = entries
            .into_iter()
            .enumerate()
            .map(|(i, options)| HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: i as i64 + 1,
                happened_at: OffsetDateTime::UNIX_EPOCH,
                kind: HistoryEventKind::WorkflowUpdateCallbacksAttached {
                    workflow_update_options: vec![options],
                },
            })
            .collect::<Vec<_>>();
        let bytes = encode_history_events(&events).unwrap();
        assert_eq!(decode_history_events(run_key(), &bytes).unwrap(), events);
    }

    #[test]
    fn held_update_callbacks_reject_malformed_or_unrelated_requests() {
        let options = tokeira_kernel::WorkflowUpdateOptionsUpdate {
            update_id: "other".into(),
            attached_request_id: "second".into(),
            attached_completion_callbacks: vec![vec![]],
        };
        let mut state = layout_state();
        state.admitted_updates.insert("u".into());
        let unrelated = BTreeMap::from([("u", vec![options])]);
        for payload in [vec![255], postcard::to_allocvec(&unrelated).unwrap()] {
            let extension = encode_extension(
                WORKFLOW_STATE_EXTENSION_MAGIC,
                &[ExtensionSection {
                    tag: HELD_UPDATE_CALLBACKS_SECTION,
                    payload,
                }],
            )
            .unwrap();
            assert!(apply_state_extension(&mut state.clone(), &extension).is_err());
        }
    }

    #[test]
    fn pre_envelope_batch_is_rejected_with_its_leading_count() {
        // Feature: continue-as-new-advice, Property 9: envelopes round-trip and
        // reject pre-envelope blobs — the 0.1.2 layout was a bare `Vec<HistoryEvent>`.
        let batch = events(3);
        let bare = encode(&history_v2::Batch(&batch)).expect("bare batch encodes");
        let error = decode_history_events(run_key(), &bare)
            .expect_err("bare batch must not decode as an envelope")
            .downcast::<BlobFormatError>()
            .expect("a format error, not a partial decode");
        assert_eq!(error.kind, "history_batch.events_data");
        assert_eq!(error.run_key, run_key());
        assert_eq!(error.observed, 3);
        assert!(error.to_string().contains("recreate the cluster"));
        assert!(
            decode_history_events(run_key(), &[])
                .expect_err("empty input is not an envelope")
                .downcast::<BlobFormatError>()
                .is_ok_and(|error| error.observed == 0)
        );
    }

    fn version(build: &str) -> WorkerDeploymentVersionRef {
        WorkerDeploymentVersionRef {
            deployment_name: "d".into(),
            build_id: build.into(),
        }
    }

    fn pinned_start(notified: Option<VersionTarget>, revision: i64) -> Transition {
        let mut state = layout_state();
        state.run_key = RunKey::derive(state.namespace_id, &state.workflow_id, state.run_id);
        state.started_at = OffsetDateTime::UNIX_EPOCH;
        let mut previous = state.clone();
        previous.run_id = RunId(Uuid::from_u128(10));
        let mut request = start_request(&state, &previous, 0);
        request.inherited_versioning_info = Some(WorkflowVersioningInfo {
            behavior: VersioningBehavior::Pinned,
            deployment_version: Some(version("b1")),
            last_notified_target_version: notified,
            last_notified_revision: revision,
            ..Default::default()
        });
        BasicKernel
            .apply(LoadedRun::Absent, Command::Start(request))
            .unwrap()
    }

    fn start_task(
        state: WorkflowState,
        target: Option<WorkerDeploymentVersionRef>,
        revision: i64,
    ) -> Transition {
        let request = StartWorkflowTaskRequest {
            worker_version: None,
            logical_seq: state.pending_workflow_task.as_ref().unwrap().logical_seq,
            worker_identity: WorkerIdentity("w".into()),
            request_id: "r".into(),
            history_size_bytes: 0,
            advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
            deployment_transition: None,
            deployment_transition_revision_number: None,
            polled_task_queue: state.task_queue.clone(),
            now: state.started_at,
            target_version_changed_enabled: true,
            target_revision_number: revision,
            target_deployment_version: target,
        };
        BasicKernel
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskStarted(request),
            )
            .unwrap()
    }

    fn revision_section(state: &WorkflowState) -> Option<(i64, i64, i64)> {
        let bytes = encode_state_extension(state).unwrap();
        if bytes.is_empty() {
            return None;
        }
        decode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &bytes)
            .unwrap()
            .iter()
            .find(|section| section.tag == TARGET_REVISIONS_SECTION)
            .map(|section| postcard::from_bytes(&section.payload).unwrap())
    }

    #[test]
    fn equivalent_pinned_starts_keep_exact_tkh2_bytes() {
        for (prior, target, revision, expected) in [
            (
                None,
                Some(version("b1")),
                7,
                "b290ada2050106e41e010000000000000008010401017701720000000001010164026231",
            ),
            (
                Some(VersionTarget::Unversioned),
                None,
                -1,
                "b290ada2050106e41e01000000000000000801040101770172000000010100",
            ),
        ] {
            let start = start_task(pinned_start(prior, 0).next_state, target, revision);
            let bytes = encode_history_events(&start.history_events).unwrap();
            assert_eq!(hex(&bytes), expected);
            assert_eq!(
                history_batch_encoded_len(&start.history_events).unwrap(),
                bytes.len() as i64
            );
            assert_eq!(revision_section(&start.next_state), None);
        }
        let repeated = start_task(
            pinned_start(Some(VersionTarget::Unversioned), 7).next_state,
            None,
            7,
        );
        assert_eq!(
            hex(&encode_history_events(&repeated.history_events).unwrap()),
            "b290ada2050106e41e01000000000000000801040101770172000000010100"
        );
        assert_eq!(revision_section(&repeated.next_state), Some((7, 0, 0)));
    }

    #[test]
    fn inline_start_after_a_signal_on_the_current_pin_requires_tkh3() {
        let first = start_task(pinned_start(None, 0).next_state, Some(version("b1")), 7);
        let now = first.next_state.started_at;
        let signaled = BasicKernel
            .apply(
                LoadedRun::Existing(first.next_state),
                Command::Signal(SignalRequest {
                    signal_name: "wake".into(),
                    input: Payloads::default(),
                    header: None,
                    links: vec![],
                    request: RequestContext::unattributed(now),
                    now,
                }),
            )
            .unwrap();
        let state = signaled.next_state;
        assert_eq!(state.buffered_events.len(), 1);
        let mut request = completion(
            &state,
            Some(version("b1")),
            VersioningBehavior::Pinned,
            vec![],
        );
        request.inline_workflow_task = Some(CompletionWorkflowTaskStart {
            scope: None,
            history_size_bytes: 0,
            advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
        });
        let completed = BasicKernel
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap();
        let events = &completed.history_events;
        assert!(events.iter().any(|event| matches!(
            event.kind,
            HistoryEventKind::WorkflowTaskStarted {
                target_revision_number: -1,
                target_deployment_version: None,
                target_worker_deployment_version_changed: false,
                ..
            }
        )));
        assert_eq!(events.iter().filter(|event| requires_v3(event)).count(), 1);
        let bytes = encode_history_events(events).unwrap();
        let key = completed.next_state.run_key;
        assert_eq!(
            decode_history_events(key, &bytes).unwrap(),
            events.as_slice()
        );
        let previous = [
            HISTORY_BATCH_ENVELOPE_VERSION,
            PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION,
        ];
        let error =
            envelope_payload("history_batch.events_data", &previous, key, &bytes).unwrap_err();
        assert_eq!(
            error.downcast::<BlobFormatError>().unwrap().observed,
            HISTORY_BATCH_V3
        );
    }

    #[tokio::test]
    async fn failed_pinned_start_round_trips_through_hot_state_and_snapshot() {
        for (revision, target, notified) in [(7, Some(version("b2")), 7), (-1, None, 0)] {
            let store = InMemoryStore::default();
            let start = pinned_start(None, 0);
            let key = start.next_state.run_key;
            let state = applied(
                store
                    .commit_transition(key, start, WriteFence::Unfenced)
                    .await
                    .unwrap(),
            );
            let task = start_task(state, target, revision);
            assert!(requires_v3(&task.history_events[0]));
            assert_eq!(
                revision_section(&task.next_state),
                Some((notified, 0, revision))
            );
            let state = applied(
                store
                    .commit_transition(key, task, WriteFence::Unfenced)
                    .await
                    .unwrap(),
            );
            let store = InMemoryStore::from_snapshot(&store.snapshot().await.unwrap()).unwrap();
            assert_eq!(
                store.load_run(key).await.unwrap(),
                LoadedRun::Existing(state.clone())
            );
            let pending = state.pending_workflow_task.as_ref().unwrap();
            let failure = WorkflowTaskFailedRequest {
                worker_version: None,
                logical_seq: pending.logical_seq,
                started_event_id: pending.started_event_id.unwrap(),
                failure_cause: WorkflowTaskFailedCause::NonDeterminismError,
                failure_details: None,
                worker_identity: WorkerIdentity("w".into()),
                request: tokeira_types::RequestContext::unattributed(state.started_at),
                now: state.started_at,
                reset_reapply: vec![],
                history_size_bytes: 0,
                advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
                terminate_reason: None,
            };
            let failed = BasicKernel
                .apply(
                    LoadedRun::Existing(state),
                    Command::WorkflowTaskFailed(failure),
                )
                .unwrap();
            let mut state = applied(
                store
                    .commit_transition(key, failed, WriteFence::Unfenced)
                    .await
                    .unwrap(),
            );
            let retry = state.pending_workflow_task.as_ref().unwrap();
            assert_eq!(retry.attempt, 2);
            assert_eq!((retry.started_event_id, retry.started_at), (None, None));
            assert!(!retry.target_worker_deployment_version_changed);
            assert!(!retry.target_version_changed_enabled);
            assert_eq!(retry.target_revision_number, 0);
            assert_eq!(retry.target_deployment_version, None);
            assert_eq!(
                revision_section(&state),
                (notified != 0).then_some((notified, 0, 0))
            );
            let bytes = encode_workflow_state(&state).unwrap();
            assert_eq!(decode_workflow_state(key, &bytes).unwrap(), state);
            let restored = InMemoryStore::from_snapshot(&store.snapshot().await.unwrap()).unwrap();
            assert_eq!(
                restored.load_run(key).await.unwrap(),
                LoadedRun::Existing(state.clone())
            );
            state
                .pending_workflow_task
                .as_mut()
                .unwrap()
                .target_revision_number = revision;
            assert_eq!(encode_workflow_state(&state).unwrap(), bytes);
        }
    }

    #[test]
    fn unversioned_transition_preserves_the_positional_state() {
        let mut state = layout_state();
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: VersioningBehavior::AutoUpgrade,
            deployment_version: Some(version("v1")),
            ..Default::default()
        });
        let old = positional_encoding(&state);
        assert_eq!(decode_workflow_state(run_key(), &old).unwrap(), state);
        state
            .start_version_transition(VersionTarget::Unversioned, 0)
            .unwrap();
        let bytes = encode_workflow_state(&state).unwrap();
        let marker = bytes.strip_prefix(old.as_slice()).unwrap();
        assert_eq!(marker, &[216, 174, 173, 162, 5, 1, 12, 0]);
        assert_eq!(workflow_state_encoded_len(&state).unwrap(), bytes.len());
        assert_eq!(positional_encoding(&positional_decode(&bytes)), old);
        assert_eq!(decode_workflow_state(run_key(), &bytes).unwrap(), state);

        state
            .start_version_transition(VersionTarget::Deployment(version("v2")), 0)
            .unwrap();
        let frozen = [
            2, 1, 1, b'd', 2, b'v', b'1', 0, 1, 1, b'd', 2, b'v', b'2', 0, 0, 0, 0, 0, 0,
        ];
        let info = state.versioning_info.as_ref().unwrap();
        assert_eq!(postcard::to_allocvec(info).unwrap(), frozen);
        assert_eq!(
            postcard::from_bytes::<WorkflowVersioningInfo>(&frozen).unwrap(),
            *info
        );
        let mut named = positional_encoding(&state);
        assert_eq!(encode_workflow_state(&state).unwrap(), named);
        assert_eq!(decode_workflow_state(run_key(), &named).unwrap(), state);
        named.extend_from_slice(marker);
        assert!(decode_workflow_state(run_key(), &named).is_err());
        assert!(apply_state_extension(&mut layout_state(), marker).is_err());
        let mut nonempty = bytes;
        *nonempty.last_mut().unwrap() = 1;
        nonempty.push(0);
        assert!(decode_workflow_state(run_key(), &nonempty).is_err());
    }

    #[test]
    fn worker_history_has_frozen_bytes_and_defaults_in_both_older_layouts() {
        let old = unhex(concat!(
            "b290ada20503",
            "06e41e0100000000000000080104010000000000000000",
            "0ae41e01000000000000000c080161017401710000000000000000",
            "0ce41e01000000000000000d01610a010177017200",
        ));
        let mut batch = decode_history_events(run_key(), &old).unwrap();
        assert_eq!(encode_history_events(&batch).unwrap(), old);
        let mut first = old.clone();
        first[0] = 0xc2;
        assert_eq!(decode_history_events(run_key(), &first).unwrap(), batch);
        let HistoryEventKind::WorkflowTaskStarted {
            worker_version,
            build_id_redirect_counter,
            ..
        } = &mut batch[0].kind
        else {
            unreachable!()
        };
        assert!(worker_version.is_none());
        assert_eq!(*build_id_redirect_counter, 0);
        *build_id_redirect_counter = 5;
        assert!(requires_v3(&batch[0]));
        let HistoryEventKind::WorkflowTaskStarted { worker_version, .. } = &mut batch[0].kind
        else {
            unreachable!()
        };
        *worker_version = Some(tokeira_kernel::WorkerVersionStamp::versioned(&BuildId(
            "b".into(),
        )));
        let HistoryEventKind::ActivityTaskScheduled {
            use_workflow_build_id,
            ..
        } = &mut batch[1].kind
        else {
            unreachable!()
        };
        assert!(!*use_workflow_build_id);
        *use_workflow_build_id = true;
        let HistoryEventKind::ActivityTaskStarted {
            activity_id,
            scheduled_event_id,
            attempt,
            identity,
            request_id,
            last_failure,
        } = batch[2].kind.clone()
        else {
            unreachable!()
        };
        batch[2].kind = HistoryEventKind::ActivityTaskStartedWithVersion {
            activity_id,
            scheduled_event_id,
            attempt,
            identity,
            request_id,
            last_failure,
            worker_version: tokeira_kernel::WorkerVersionStamp {
                build_id: "c".into(),
                use_versioning: false,
            },
            build_id_redirect_counter: 0,
        };
        assert!(batch.iter().all(requires_v3));
        // Keep the nonzero counter distinct from the deployment revision.
        // The last tag is also the one stored before a running task flushes.
        let frozen = unhex(concat!(
            "b390ada20503",
            "06e41e010000000000000008010401000000000000000000010162010a0000",
            "0ae41e01000000000000000c080161017401710000000000000001000000",
            "0ce41e01000000000000004601610a010177017200016300000000",
        ));
        assert_eq!(encode_history_events(&batch).unwrap(), frozen);
        assert_eq!(decode_history_events(run_key(), &frozen).unwrap(), batch);
        assert_eq!(
            history_batch_encoded_len(&batch).unwrap(),
            frozen.len() as i64
        );
        let mut state = layout_state();
        let empty = positional_encoding(&state);
        state.buffered_events.push(tokeira_kernel::BufferedEvent {
            kind: batch[2].kind.clone(),
            admitted_at: batch[2].happened_at,
            principal: None,
        });
        let bytes = encode_workflow_state(&state).unwrap();
        // The frozen state ends with two empty vectors. The buffer embeds
        // the event kind directly, without a history envelope or event ID.
        let mut expected = empty.strip_suffix(&[0, 0]).unwrap().to_vec();
        expected.extend(unhex(
            "01e41e01000000000000004601610a010177017200016300000000",
        ));
        assert_eq!(bytes, expected);
        assert_eq!(decode_workflow_state(run_key(), &bytes).unwrap(), state);
    }

    #[test]
    fn tkw5_requires_nexus_inheritance_or_activity_builds() {
        let run = layout_state();
        let bytes = encode(&(WORKFLOW_STATE_V5, &run, false, None::<BuildId>, 0u8)).unwrap();
        let error = decode_workflow_state(run_key(), &bytes).unwrap_err();
        assert_eq!(
            error.downcast_ref::<StateExtensionError>().unwrap().defect,
            "invalid TKW5 routing or Nexus data"
        );
    }

    fn pending_offer(offered: tokeira_kernel::OfferedBuild) -> tokeira_kernel::ActivityState {
        let mut pending = activity("a");
        pending.deployment = None;
        pending.build_id = Some(BuildId(String::new()));
        pending.started_at = None;
        pending.started_event_id = None;
        pending.worker_versioning.offered_build = Some(offered);
        pending
    }

    fn run_with(activities: Vec<tokeira_kernel::ActivityState>) -> WorkflowState {
        let mut run = layout_state();
        run.activities.clear();
        for activity in activities {
            run.activities
                .insert(activity.activity_id.clone(), activity);
        }
        run
    }

    fn defect(error: anyhow::Error) -> &'static str {
        error.downcast_ref::<StateExtensionError>().unwrap().defect
    }

    #[test]
    fn offered_builds_are_positional_and_only_for_pending_compatible_attempts() {
        use tokeira_kernel::OfferedBuild;
        let build = OfferedBuild::Build(BuildId("b".into()));
        for (offered, frozen) in [
            (build.clone(), "0101610a000001010162"),
            (OfferedBuild::Unversioned, "0101610a00000100"),
        ] {
            let run = run_with(vec![pending_offer(offered)]);
            assert_eq!(
                encode(&ActivityBuilds::capture(&run)).unwrap(),
                unhex(frozen)
            );
            let bytes = encode_workflow_state(&run).unwrap();
            assert!(is_tkw5(&bytes));
            assert_eq!(decode_workflow_state(run.run_key, &bytes).unwrap(), run);
        }

        // A start, the workflow arm or an empty build never carries an
        // offer. The commit refuses such a state before it is written, and
        // the reader refuses its bytes.
        let mut started = pending_offer(build.clone());
        started.started_at = Some(at(1));
        let mut recorded_start = pending_offer(build.clone());
        recorded_start.started_event_id = Some(9);
        let mut workflow_arm = pending_offer(build.clone());
        workflow_arm.worker_versioning.assignment =
            Some(tokeira_kernel::ActivityBuildAssignment::Workflow);
        let mut independent = pending_offer(build);
        independent.build_id = Some(BuildId("other".into()));
        let empty = pending_offer(OfferedBuild::Build(BuildId(String::new())));
        for activity in [started, recorded_start, workflow_arm, independent, empty] {
            let run = run_with(vec![activity]);
            let expected = "offered build without a pending compatible attempt";
            assert_eq!(validate_state_extension(&run), Err(expected));
            assert_eq!(defect(encode_workflow_state(&run).unwrap_err()), expected);
            assert_eq!(
                defect(workflow_state_encoded_len(&run).unwrap_err()),
                expected
            );
            let bytes = encode(&HotState(&run)).unwrap();
            assert_eq!(
                defect(decode_workflow_state(run_key(), &bytes).unwrap_err()),
                expected
            );
        }
    }

    // Each refusal names the positional record that cannot belong to the
    // run it was read with.
    #[test]
    fn activity_builds_refuse_records_that_do_not_fit_the_run() {
        let entry = |id: &str, schedule: i64| ActivityBuild {
            id: id.into(),
            schedule,
            assignment: Some(tokeira_kernel::ActivityBuildAssignment::Workflow),
            deployment_seen: false,
            offered: None,
        };
        let mut first = activity("a");
        first.schedule_event_id = 5;
        let mut second = activity("b");
        second.schedule_event_id = 6;
        let run = run_with(vec![first, second]);
        let empty = ActivityBuild {
            assignment: None,
            ..entry("a", 5)
        };
        for (builds, expected) in [
            (
                vec![entry("b", 6), entry("a", 5)],
                "activity builds out of order or listed twice",
            ),
            (
                vec![entry("a", 5), entry("a", 5)],
                "activity builds out of order or listed twice",
            ),
            (
                vec![entry("c", 5)],
                "activity build without its pending schedule",
            ),
            (
                vec![entry("a", 6)],
                "activity build without its pending schedule",
            ),
            (vec![empty], "empty positional activity build"),
        ] {
            let mut target = run.clone();
            assert_eq!(ActivityBuilds(builds).apply(&mut target), Err(expected));
        }
        let mut target = run.clone();
        ActivityBuilds(vec![entry("a", 5), entry("b", 6)])
            .apply(&mut target)
            .unwrap();
        assert!(
            target
                .activities
                .values()
                .all(|activity| activity.worker_versioning.assignment
                    == Some(tokeira_kernel::ActivityBuildAssignment::Workflow))
        );
    }

    // Section 14 belongs to the image of the run it was written with. An
    // entry that disagrees with the positional data is dropped for Describe,
    // and the run still loads with its positional data intact.
    #[test]
    fn worker_observations_disagreeing_with_positional_data_are_discarded() {
        let independent =
            tokeira_kernel::ActivityBuildAssignment::Independent(BuildId("other".into()));
        let mut seen = activity("a");
        seen.schedule_event_id = 5;
        seen.worker_versioning.deployment_seen = true;
        seen.worker_versioning.assignment = Some(independent.clone());
        let run = run_with(vec![seen]);
        let observation =
            |deployment: bool, assignment| tokeira_kernel::state::ActivityVersioning {
                last_deployment: deployment.then(|| version("v1")),
                assignment,
                ..Default::default()
            };
        let mut unseen = run.clone();
        unseen
            .activities
            .get_mut("a")
            .unwrap()
            .worker_versioning
            .deployment_seen = false;
        unseen
            .activities
            .get_mut("a")
            .unwrap()
            .worker_versioning
            .assignment = None;
        for (target, entry) in [
            (&run, observation(false, Some(independent.clone()))),
            (&unseen, observation(true, None)),
            (
                &run,
                observation(
                    true,
                    Some(tokeira_kernel::ActivityBuildAssignment::Workflow),
                ),
            ),
        ] {
            let payload = encode(&vec![("a".to_owned(), 5i64, entry)]).unwrap();
            let mut applied = target.clone();
            assert_eq!(
                apply_worker_observations(&mut applied, &payload),
                Err("activity observation disagrees with positional build data")
            );
            let mut bytes = encode(&HotState(target)).unwrap();
            bytes.extend(
                encode_extension(
                    WORKFLOW_STATE_EXTENSION_MAGIC,
                    &[ExtensionSection {
                        tag: WORKER_OBSERVATIONS_SECTION,
                        payload,
                    }],
                )
                .unwrap(),
            );
            assert_eq!(
                &decode_workflow_state(target.run_key, &bytes).unwrap(),
                target
            );
        }
        let agreeing = encode(&vec![(
            "a".to_owned(),
            5i64,
            observation(true, Some(independent)),
        )])
        .unwrap();
        let mut applied = run.clone();
        apply_worker_observations(&mut applied, &agreeing).unwrap();
        assert_eq!(
            applied.activities["a"].worker_versioning.last_deployment,
            Some(version("v1"))
        );
    }

    // Go SDK workers ask activities to follow the workflow's build by
    // default. Without a versioned worker such a run has nothing to keep
    // beside its positional state.
    #[test]
    fn unversioned_compatible_activity_keeps_tkw4() {
        let mut compatible = activity("a");
        compatible.deployment = None;
        compatible.build_id = Some(BuildId(String::new()));
        compatible.started_at = None;
        compatible.started_event_id = None;
        let mut run = layout_state();
        run.activities.clear();
        run.activities.insert("a".into(), compatible);
        let bytes = encode_workflow_state(&run).unwrap();
        assert_eq!(
            workflow_state_envelope(&bytes),
            WORKFLOW_STATE_ENVELOPE_VERSION
        );
        assert_eq!(decode_workflow_state(run.run_key, &bytes).unwrap(), run);
    }

    #[test]
    fn inherited_build_is_positional_even_without_worker_observations() {
        let mut run = layout_state();
        run.build_id = Some(BuildId("current".into()));
        run.inherited_build_id = Some(BuildId("parent".into()));
        let mut frozen = encode(&(WORKFLOW_STATE_V5, &run)).unwrap();
        frozen.extend(unhex("000106706172656e7400"));
        assert_eq!(encode_workflow_state(&run).unwrap(), frozen);
        assert_eq!(workflow_state_encoded_len(&run).unwrap(), frozen.len());
        assert_eq!(decode_workflow_state(run.run_key, &frozen).unwrap(), run);
        assert!(decode_workflow_state(run.run_key, &frozen[..frozen.len() - 1]).is_err());
        let bad = ExtensionSection {
            tag: WORKER_OBSERVATIONS_SECTION,
            payload: vec![0xff],
        };
        let mut damaged = frozen.clone();
        damaged.extend(encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &[bad]).unwrap());
        let loaded = decode_workflow_state(run.run_key, &damaged).unwrap();
        assert_eq!(loaded, run);
        assert_eq!(encode_workflow_state(&loaded).unwrap(), frozen);
        run.inherited_build_id = Some(BuildId(String::new()));
        assert!(encode_workflow_state(&run).is_err());
        assert!(decode_workflow_state(run.run_key, &encode(&HotState(&run)).unwrap()).is_err());
    }

    #[test]
    fn worker_observations_have_stable_bytes_for_both_build_assignments() {
        let mut state = layout_state();
        state.versioning_info = Some(WorkflowVersioningInfo::default());
        let mut independent = activity("a");
        independent.schedule_event_id = 5;
        let mut linked = activity("b");
        linked.schedule_event_id = 6;
        state.activities.insert("b".into(), linked);
        state.activities.insert("a".into(), independent);
        let mut restored = state.clone();
        let worker = &mut state.activities.get_mut("a").unwrap().worker_versioning;
        worker.deployment_seen = true;
        worker.last_deployment = Some(version("v1"));
        worker.assignment = Some(tokeira_kernel::state::ActivityBuildAssignment::Independent(
            BuildId("other".into()),
        ));
        state
            .activities
            .get_mut("b")
            .unwrap()
            .worker_versioning
            .assignment = Some(tokeira_kernel::state::ActivityBuildAssignment::Workflow);

        // Freeze both enum discriminants as well as the order of the fields
        // and the schedule IDs. A round trip alone permits a coordinated reorder.
        let frozen = unhex(concat!(
            "d8aeada205010e1201",
            "01610a0101640276310101056f74686572",
        ));
        assert_eq!(encode_state_extension(&state).unwrap(), frozen);
        let builds = ActivityBuilds::capture(&state);
        assert_eq!(
            encode(&builds).unwrap(),
            unhex("0201610a0101056f74686572010001620c01000000")
        );
        builds.apply(&mut restored).unwrap();
        apply_state_extension(&mut restored, &frozen).unwrap();
        assert_eq!(restored, state);
    }

    #[test]
    fn worker_observations_round_trip_without_changing_positional_state() {
        let mut state = layout_state();
        state.activities.insert("a".into(), activity("a"));
        assert!(state.versioning_info.is_none());
        let old = state.clone();
        let worker = &mut state.activities.get_mut("a").unwrap().worker_versioning;
        worker.deployment_seen = true;
        worker.last_deployment = Some(version("v1"));
        worker.assignment = Some(tokeira_kernel::state::ActivityBuildAssignment::Independent(
            BuildId("other".into()),
        ));
        assert_eq!(encode(&state).unwrap(), encode(&old).unwrap());
        let bytes = encode_workflow_state(&state).unwrap();
        assert_eq!(decode_workflow_state(state.run_key, &bytes).unwrap(), state);
    }

    #[test]
    fn mismatched_worker_observations_are_discarded_together_and_counted() {
        let mut run = layout_state();
        run.activities.insert("a".into(), activity("a"));
        run.activities.insert("b".into(), activity("b"));
        run.inherited_build_id = Some(BuildId("parent".into()));
        for activity in run.activities.values_mut() {
            activity.worker_versioning.deployment_seen = true;
        }
        let mut observed = run.clone();
        for activity in observed.activities.values_mut() {
            activity.worker_versioning.last_deployment = Some(version("v1"));
        }
        run.activities.get_mut("b").unwrap().schedule_event_id += 1;
        let mut bytes = encode(&HotState(&run)).unwrap();
        bytes.extend(encode_state_extension(&observed).unwrap());
        let recorder = DebuggingRecorder::new();
        let restored = with_local_recorder(&recorder, || {
            decode_workflow_state(run.run_key, &bytes).unwrap()
        });
        assert_eq!(restored, run);
        let snapshot = recorder.snapshotter().snapshot().into_vec();
        let (key, _, _, value) = snapshot
            .iter()
            .find(|(key, ..)| key.key().name() == crate::metrics::WORKER_OBSERVATIONS_DROPPED_TOTAL)
            .unwrap();
        assert_eq!(key.key().labels().count(), 0);
        assert_eq!(*value, DebugValue::Counter(1));
    }

    fn scheduled_builds() -> WorkflowState {
        let mut run = layout_state();
        run.activities.clear();
        run.build_id = Some(BuildId("b".into()));
        let schedules = [("linked", true), ("independent", false)]
            .into_iter()
            .map(
                |(id, linked)| tokeira_kernel::WorkflowCommand::ScheduleActivity {
                    activity_id: id.into(),
                    activity_type: "work".into(),
                    task_queue: run.task_queue.clone(),
                    input: Payloads::default(),
                    header: None,
                    request_eager_execution: false,
                    use_workflow_build_id: linked,
                    retry_policy: activity(id).retry_policy,
                    deployment: None,
                    build_id: None,
                    schedule_to_close_timeout: None,
                    schedule_to_start_timeout: None,
                    start_to_close_timeout: Some(Duration::minutes(1)),
                    heartbeat_timeout: None,
                    priority: None,
                },
            )
            .collect();
        let request = completion(&run, None, VersioningBehavior::Unspecified, schedules);
        BasicKernel
            .apply(
                LoadedRun::Existing(run),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap()
            .next_state
    }

    // Replace any observations with an unreadable section. A legacy run
    // without a deployment start writes none, so this also covers a reader
    // that finds the section where none was written.
    fn discard_observations(state: &WorkflowState) -> WorkflowState {
        let mut sections = decode_extension(
            WORKFLOW_STATE_EXTENSION_MAGIC,
            &encode_state_extension(state).unwrap(),
        )
        .unwrap();
        sections.retain(|section| section.tag != WORKER_OBSERVATIONS_SECTION);
        sections.push(ExtensionSection {
            tag: WORKER_OBSERVATIONS_SECTION,
            payload: vec![0xff],
        });
        sections.sort_by_key(|section| section.tag);
        let extension = encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &sections).unwrap();
        let mut bytes = encode(&HotState(state)).unwrap();
        bytes.extend(extension);
        decode_workflow_state(state.run_key, &bytes).unwrap()
    }

    #[test]
    fn discarded_worker_observations_preserve_activity_dispatch() {
        let state = scheduled_builds();
        let home = tokeira_types::ShardId(0);
        let rows = crate::derive_activity_dispatch(&state, home).unwrap();
        let restored = discard_observations(&state);
        assert_eq!(
            restored.activities["linked"].worker_versioning.assignment,
            Some(tokeira_kernel::ActivityBuildAssignment::Workflow)
        );
        assert_eq!(
            restored
                .activity_dispatch_queue(&restored.activities["linked"])
                .build_id,
            Some(BuildId("b".into()))
        );
        assert_eq!(
            restored
                .activity_dispatch_queue(&restored.activities["independent"])
                .build_id,
            None
        );
        assert_eq!(
            crate::derive_activity_dispatch(&restored, home).unwrap(),
            rows
        );
    }

    #[test]
    fn discarded_worker_observations_preserve_transient_timeout_cancel_and_next_start() {
        let stamp = tokeira_kernel::WorkerVersionStamp::versioned(&BuildId("b".into()));
        let state = discard_observations(&scheduled_builds());
        let activity = &state.activities["linked"];
        let receipt = tokeira_kernel::ActivityStartReceipt {
            request_id: Uuid::from_u128(42),
            schedule_event_id: activity.schedule_event_id,
            attempt: activity.attempt,
            offered_stamp: activity.stamp,
            worker_identity: WorkerIdentity("worker".into()),
            selected_queue: state.activity_dispatch_queue(activity),
            dispatch_revision: 0,
        };
        let now = activity.scheduled_at;
        let start = BasicKernel
            .apply_activity_started(
                LoadedRun::Existing(state),
                tokeira_kernel::ActivityStartRequest {
                    request_id: Some(receipt.request_id),
                    activity_id: "linked".into(),
                    identity: receipt.worker_identity.clone(),
                    principal: None,
                    deployment: None,
                    worker_version: Some(stamp.clone()),
                    mode: tokeira_kernel::ActivityStartMode::Poll,
                    now,
                },
            )
            .unwrap();
        assert!(start.history_events.is_empty());
        let mut started = start.next_state;
        assert_eq!(
            started.activities["linked"].worker_versioning.assignment,
            Some(tokeira_kernel::ActivityBuildAssignment::Workflow)
        );
        started
            .activity_start_receipts
            .insert("linked".into(), receipt);
        let restored = discard_observations(&started);
        for resolution in [
            tokeira_kernel::ActivityResolution::TimedOut {
                timeout_type: "START_TO_CLOSE".into(),
                retry_state: tokeira_kernel::RetryState::Timeout,
                failure: None,
            },
            tokeira_kernel::ActivityResolution::Canceled { details: None },
        ] {
            let mut run = restored.clone();
            run.activities.get_mut("linked").unwrap().cancel_requested = matches!(
                resolution,
                tokeira_kernel::ActivityResolution::Canceled { .. }
            );
            let closed = BasicKernel
                .apply(
                    LoadedRun::Existing(run),
                    Command::ActivityResolved(tokeira_kernel::ActivityResolvedRequest {
                        activity_id: "linked".into(),
                        worker_version: None,
                        worker_identity: None,
                        resolution,
                        request: RequestContext::unattributed(now),
                        now,
                    }),
                )
                .unwrap();
            assert!(matches!(&closed.history_events[0].kind,
                HistoryEventKind::ActivityTaskStartedWithVersion { worker_version, .. } if worker_version == &stamp));
        }
    }

    #[test]
    fn unreadable_worker_observations_require_an_intact_frame_to_skip() {
        let mut run = layout_state();
        run.signal_count = 7;
        let mut sections = decode_extension(
            WORKFLOW_STATE_EXTENSION_MAGIC,
            &encode_state_extension(&run).unwrap(),
        )
        .unwrap();
        sections.push(ExtensionSection {
            tag: WORKER_OBSERVATIONS_SECTION,
            payload: vec![0xff],
        });
        let extension = encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &sections).unwrap();
        let mut bytes = with_extension(&run, &extension);
        assert_eq!(decode_workflow_state(run.run_key, &bytes).unwrap(), run);
        bytes.pop();
        assert!(decode_workflow_state(run.run_key, &bytes).is_err());
    }

    #[test]
    fn workflow_task_build_preserves_the_positional_state() {
        let mut state = layout_state();
        let old = positional_encoding(&state);
        assert_eq!(encode_workflow_state(&state).unwrap(), old);
        state.workflow_task_build = Some(tokeira_types::BuildId("b".into()));
        state.workflow_task_redirect_counter = 1;
        let bytes = encode_workflow_state(&state).unwrap();
        assert_eq!(
            bytes.strip_prefix(old.as_slice()).unwrap(),
            &[216, 174, 173, 162, 5, 1, 15, 4, 1, 1, b'b', 2]
        );
        assert_eq!(decode_workflow_state(run_key(), &bytes).unwrap(), state);
        assert_eq!(workflow_state_encoded_len(&state).unwrap(), bytes.len());
        assert_eq!(positional_encoding(&positional_decode(&bytes)), old);

        let section = |payload: &(Option<&str>, i64)| {
            encode_extension(
                WORKFLOW_STATE_EXTENSION_MAGIC,
                &[ExtensionSection {
                    tag: WORKFLOW_TASK_BUILD_SECTION,
                    payload: postcard::to_allocvec(payload).unwrap(),
                }],
            )
            .unwrap()
        };
        let mut unstarted = layout_state();
        unstarted.pending_workflow_task = None;
        let mut kept = unstarted.clone();
        apply_state_extension(&mut kept, &section(&(Some("b"), 0))).unwrap();
        assert_eq!(kept.workflow_task_build, state.workflow_task_build);
        for (mut target, payload) in [
            (unstarted, (None, 1)),
            (layout_state(), (Some(""), 0)),
            (layout_state(), (Some("b"), -1)),
            (layout_state(), (None, 0)),
        ] {
            assert!(apply_state_extension(&mut target, &section(&payload)).is_err());
        }

        // A commit refuses each state the reader would refuse, before
        // either store writes it.
        let mut unstarted = layout_state();
        unstarted.pending_workflow_task = None;
        unstarted.workflow_task_redirect_counter = 1;
        let mut empty = layout_state();
        empty.workflow_task_build = Some(tokeira_types::BuildId(String::new()));
        let mut negative = layout_state();
        negative.workflow_task_redirect_counter = -1;
        for run in [unstarted, empty, negative] {
            let expected = "invalid workflow task build";
            assert_eq!(validate_state_extension(&run), Err(expected));
            assert_eq!(defect(encode_workflow_state(&run).unwrap_err()), expected);
            assert_eq!(
                defect(workflow_state_encoded_len(&run).unwrap_err()),
                expected
            );
        }
    }

    #[test]
    fn target_revisions_preserve_the_positional_state() {
        let mut state = layout_state();
        state.versioning_info = Some(tokeira_kernel::WorkflowVersioningInfo {
            last_notified_target_version: Some(tokeira_kernel::VersionTarget::Unversioned),
            declined_target_version_upgrade: Some(tokeira_kernel::VersionTarget::Unversioned),
            ..Default::default()
        });
        let old = positional_encoding(&state);
        assert_eq!(encode_workflow_state(&state).unwrap(), old);
        assert_eq!(decode_workflow_state(run_key(), &old).unwrap(), state);
        let info = state.versioning_info.as_mut().unwrap();
        info.last_notified_revision = 7;
        info.declined_revision = 4;
        state
            .pending_workflow_task
            .as_mut()
            .unwrap()
            .target_revision_number = -1;
        let bytes = encode_workflow_state(&state).unwrap();
        assert_eq!(
            bytes.strip_prefix(old.as_slice()).unwrap(),
            // Tag 10 belongs to held callbacks. The revision tuple uses 13.
            &[216, 174, 173, 162, 5, 1, 13, 3, 14, 8, 1]
        );
        assert_eq!(decode_workflow_state(run_key(), &bytes).unwrap(), state);
        assert_eq!(workflow_state_encoded_len(&state).unwrap(), bytes.len());
        assert_eq!(positional_encoding(&positional_decode(&bytes)), old);
        let mut bad = bytes;
        *bad.last_mut().unwrap() = 3;
        assert!(
            decode_workflow_state(run_key(), &bad)
                .unwrap_err()
                .downcast::<StateExtensionError>()
                .is_ok()
        );
    }

    #[test]
    fn frozen_tkh3_starts_and_annotations_before_a_nexus_failure_keep_their_offsets() {
        // The shared TKH3 fixture includes the decline (7) and task revision
        // (9) before the annotations. A missing slot shifts the next event.
        let bytes = unhex(concat!(
            "b390ada20503",
            "02e41e0100000000000000370000017701710000000000000000000001000014000000000000000000000000000000000001010101640162000008000000000100000e00000000",
            "04e41e01000000000000000801020100000000000101120000000100010000",
            "06e41e010000000000000045026f700e0301020300000000",
        ));
        let batch = decode_history_events(run_key(), &bytes).unwrap();
        assert!(
            matches!(&batch[0].kind, HistoryEventKind::WorkflowExecutionStartedV2 {
            versioning_info: Some(info), ..
        } if info.declined_revision == 7 && info.declined_target_version_upgrade == Some(VersionTarget::Unversioned))
        );
        assert!(matches!(
            batch[1].kind,
            HistoryEventKind::WorkflowTaskStarted {
                target_revision_number: 9,
                ..
            }
        ));
        assert_eq!(batch[1].event_group_markers, [EventGroupMarker::Unset]);
        assert_eq!(batch[1].user_metadata, Some(UserMetadata::default()));
        assert!(
            matches!(&batch[2].kind, HistoryEventKind::NexusOperationCanceledWithFailure { failure, .. } if failure.data == [1, 2, 3])
        );
        assert_eq!(encode_history_events(&batch).unwrap(), bytes);
        assert_eq!(
            history_batch_encoded_len(&batch).unwrap(),
            bytes.len() as i64
        );
    }

    #[test]
    fn frozen_explicitly_empty_inherited_build_alone_selects_tkh3() {
        let bytes = unhex(concat!(
            "b390ada20501",
            "02e41e010000000000000037010000",
            "017701710000000000000000000001000014000000000000000000000000000000000001010101640162000008000000000100000000000000",
        ));
        let batch = decode_history_events(run_key(), &bytes).unwrap();
        assert!(
            matches!(&batch[0].kind, HistoryEventKind::WorkflowExecutionStartedV2 {
            inherited_build_id: Some(BuildId(id)), source_version_stamp: None, ..
        } if id.is_empty())
        );
        assert!(requires_v3(&batch[0]));
        assert_eq!(encode_history_events(&batch).unwrap(), bytes);
        assert_eq!(
            history_batch_encoded_len(&batch).unwrap(),
            bytes.len() as i64
        );
    }

    #[test]
    fn frozen_legacy_inheritance_uses_only_tkh3() {
        let bytes = unhex(concat!(
            "b390ada20502",
            "02e41e01000000000000003701016101016201",
            "017701710000000000000000000001000014000000000000000000000000000000000001010101640162000008000000000100000000000000",
            "04e41e01000000000000003401021000000000000000000000000000000000",
            "01770171000000000000140000000000000000000000",
        ));
        let mut batch = decode_history_events(run_key(), &bytes).unwrap();
        let start = &batch[0].kind;
        assert_eq!(start.inherited_build_id().unwrap().0, "a");
        assert_eq!(
            start.source_version_stamp(),
            Some(&tokeira_kernel::WorkerVersionStamp::versioned(&BuildId(
                "b".into()
            )))
        );
        assert!(batch[1].kind.inherit_build_id());
        assert_eq!(encode_history_events(&batch).unwrap(), bytes);
        assert_eq!(
            history_batch_encoded_len(&batch).unwrap(),
            bytes.len() as i64
        );
        assert!(batch.iter().all(requires_v3));
        let HistoryEventKind::WorkflowExecutionStartedV2 {
            inherited_build_id, ..
        } = &mut batch[0].kind
        else {
            unreachable!()
        };
        *inherited_build_id = None;
        assert!(requires_v3(&batch[0]));
        for id in ["a", ""] {
            let HistoryEventKind::WorkflowExecutionStartedV2 {
                inherited_build_id,
                source_version_stamp,
                ..
            } = &mut batch[0].kind
            else {
                unreachable!()
            };
            *source_version_stamp = None;
            *inherited_build_id = Some(BuildId(id.into()));
            let start = &batch[..1];
            assert!(requires_v3(&start[0]));
            let bytes = encode_history_events(start).unwrap();
            assert_eq!(decode_history_events(run_key(), &bytes).unwrap(), start);
        }
    }

    #[test]
    fn target_revisions_select_the_shared_history_envelope() {
        // Frozen TKH2 start with an unversioned decline, followed by a
        // task start. TKH3 assigns revisions 7 and 9 to the two observations.
        let old = unhex(
            "b290ada2050202e41e010000000000000037017701710000000000000000000001000014000000000000000000000000000000000001010101640162000008000000000100000004e41e0100000000000000080102010000000000010100",
        );
        // The revision fixture uses the shared TKH3 magic (b3).
        let revised = unhex(
            "b390ada2050202e41e0100000000000000370000017701710000000000000000000001000014000000000000000000000000000000000001010101640162000008000000000100000e0000000004e41e01000000000000000801020100000000000101120000000000",
        );
        let mut batch = decode_history_events(run_key(), &old).unwrap();
        assert_eq!(encode_history_events(&batch).unwrap(), old);
        assert!(batch[0].kind.inherited_build_id().is_none());
        assert!(batch[0].kind.source_version_stamp().is_none());
        let HistoryEventKind::WorkflowExecutionStartedV2 {
            versioning_info: Some(info),
            ..
        } = &mut batch[0].kind
        else {
            unreachable!()
        };
        assert_eq!(
            info.declined_target_version_upgrade,
            Some(tokeira_kernel::VersionTarget::Unversioned)
        );
        assert_eq!(
            (info.last_notified_revision, info.declined_revision),
            (0, 0)
        );
        info.declined_revision = 7;
        assert!(requires_v3(&batch[0]));
        let HistoryEventKind::WorkflowTaskStarted {
            target_revision_number,
            ..
        } = &mut batch[1].kind
        else {
            unreachable!()
        };
        assert_eq!(*target_revision_number, 0);
        *target_revision_number = 9;
        assert!(requires_v3(&batch[1]));
        assert_eq!(encode_history_events(&batch).unwrap(), revised);
        assert_eq!(decode_history_events(run_key(), &revised).unwrap(), batch);
        assert_eq!(
            history_batch_encoded_len(&batch).unwrap(),
            revised.len() as i64
        );
        let previous = [
            HISTORY_BATCH_ENVELOPE_VERSION,
            PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION,
        ];
        let error = envelope_payload("history_batch.events_data", &previous, run_key(), &revised)
            .unwrap_err();
        assert_eq!(
            error.downcast::<BlobFormatError>().unwrap().observed,
            HISTORY_BATCH_V3
        );
    }

    #[test]
    fn child_override_selects_the_shared_history_envelope() {
        // Hand-encoded from the three-field Event and Kind definition in
        // codec/history_v2.rs at c948b21499e8, independent of today's encoder.
        // Signed fields are zigzag varints. The nonzero final policy and the
        // following event ID make an inserted option tag unambiguous.
        const ORIGINAL: &[u8] = b"\xb2\x90\xad\xa2\x05\x02\
            \x02\xe4\x1e\x01\0\0\0\0\0\0\0\
            \x3b\x02\x01c\x01w\x01q\0\
            \x10\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\
            \0\0\0\0\0\0\x14\0\0\0\0\0\x02\
            \x04\xe4\x1e\x01\0\0\0\0\0\0\0\
            \x07\x02\x07queue-2\x14\0\x01";
        // The child option also uses the shared TKH3 magic (179). TKH2 ends at the reuse policy.
        const OVERRIDDEN: &[u8] = &[
            179, 144, 173, 162, 5, 2, 2, 228, 30, 1, 0, 0, 0, 0, 0, 0, 0, 59, 1, 2, 1, 99, 1, 119,
            1, 113, 0, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 20, 0,
            0, 0, 0, 0, 2, 1, 2, 1, 100, 1, 98, 0, 0, 4, 228, 30, 1, 0, 0, 0, 0, 0, 0, 0, 7, 2, 7,
            113, 117, 101, 117, 101, 45, 50, 20, 0, 1, 0, 0,
        ];
        let mut batch = events(2);
        batch[0].kind = HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
            inherit_build_id: false,
            workflow_task_completed_event_id: 1,
            child_workflow_id: WorkflowId("c".into()),
            workflow_type: WorkflowType("w".into()),
            task_queue: TaskQueueName("q".into()),
            input: Payloads::default(),
            namespace_id: NamespaceId(Uuid::nil()),
            namespace: None,
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            cron_schedule: None,
            parent_close_policy: tokeira_kernel::ParentClosePolicy::Terminate,
            priority: None,
            reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::RejectDuplicate,
            versioning_override: None,
        };
        let old = encode_history_events(&batch).unwrap();
        assert_eq!(
            history_batch_encoded_len(&batch).unwrap(),
            ORIGINAL.len() as i64
        );
        let mut new = batch.clone();
        let HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
            inherit_build_id, ..
        } = &mut new[0].kind
        else {
            unreachable!()
        };
        *inherit_build_id = true;
        assert!(requires_v3(&new[0]));
        let HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
            versioning_override,
            ..
        } = &mut new[0].kind
        else {
            unreachable!()
        };
        *versioning_override = Some(tokeira_kernel::VersioningOverride::OneTime {
            target: tokeira_kernel::WorkerDeploymentVersionRef {
                deployment_name: "d".into(),
                build_id: "b".into(),
            },
        });
        let bytes = encode_history_events(&new).unwrap();
        assert_eq!(old, ORIGINAL);
        assert_eq!(bytes, OVERRIDDEN);
        assert_eq!(decode_history_events(run_key(), ORIGINAL).unwrap(), batch);
        assert_eq!(decode_history_events(run_key(), OVERRIDDEN).unwrap(), new);
        assert_eq!(
            history_batch_encoded_len(&new).unwrap(),
            OVERRIDDEN.len() as i64
        );
        let previous = [
            HISTORY_BATCH_ENVELOPE_VERSION,
            PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION,
        ];
        let err = envelope_payload(
            "history_batch.events_data",
            &previous,
            run_key(),
            OVERRIDDEN,
        )
        .unwrap_err();
        assert_eq!(
            err.downcast::<BlobFormatError>().unwrap().observed,
            HISTORY_BATCH_V3
        );

        // Splitting isolates the child override from the TKH3 cancellation.
        new[1].kind = HistoryEventKind::NexusOperationCanceledWithFailure {
            operation_id: "op".into(),
            scheduled_event_id: 7,
            failure: Payload::new(vec![1, 2, 3]),
        };
        let mixed = encode_history_events(&new).unwrap();
        assert_eq!(decode_history_events(run_key(), &mixed).unwrap(), new);
        let cuts = reset_history_batches(&new, &[None, None], mixed.len() - 1).unwrap();
        assert_eq!(cuts, [0..1, 1..2]);
        for cut in cuts {
            let bytes = encode_history_events(&new[cut.clone()]).unwrap();
            assert_eq!(
                postcard::take_from_bytes::<u32>(&bytes).unwrap().0,
                HISTORY_BATCH_V3
            );
            assert_eq!(decode_history_events(run_key(), &bytes).unwrap(), new[cut]);
        }
    }

    #[test]
    fn reported_cause_round_trips_in_hot_state_and_unannotated_history() {
        let mut state = layout_state();
        let cause = WorkflowTaskFailedCause::Reported(38);
        assert_eq!(
            encode(&WorkflowTaskFailedCause::PendingNexusOperationsLimitExceeded).unwrap(),
            [24]
        );
        assert_eq!(encode(&cause).unwrap(), [25, 76]);
        state.last_workflow_task_problem = Some(WorkflowTaskProblem::Failed(cause.clone()));
        let bytes = encode_workflow_state(&state).unwrap();
        assert_eq!(
            postcard::take_from_bytes::<u32>(&bytes).unwrap().0,
            WORKFLOW_STATE_ENVELOPE_VERSION
        );
        let loaded = decode_workflow_state(state.run_key, &bytes).unwrap();
        assert_eq!(
            loaded.last_workflow_task_problem,
            state.last_workflow_task_problem
        );

        let mut batch = events(1);
        batch[0].kind = HistoryEventKind::WorkflowTaskFailed {
            logical_seq: LogicalTaskSeq(1),
            scheduled_event_id: 2,
            started_event_id: 3,
            failure_cause: cause,
            failure_details: None,
            identity: WorkerIdentity("worker".into()),
            base_run_id: None,
            new_run_id: None,
            fork_event_version: None,
            fork_event_id: None,
        };
        batch[0].event_id = 4;
        let bytes = encode_history_events(&batch).unwrap();
        assert_eq!(
            postcard::take_from_bytes::<u32>(&bytes).unwrap().0,
            HISTORY_BATCH_ENVELOPE_VERSION
        );
        assert_eq!(decode_history_events(state.run_key, &bytes).unwrap(), batch);
    }

    #[test]
    fn history_batch_encoded_len_is_the_enveloped_size() {
        let batch = events(2);
        let encoded = encode_history_events(&batch).expect("encodes");
        assert_eq!(
            history_batch_encoded_len(&batch).expect("size"),
            i64::try_from(encoded.len()).expect("fits")
        );
        assert!(history_batch_encoded_len(&[]).expect("size") > 0);
    }

    proptest! {
        // Feature: continue-as-new-advice, Property 9: envelopes round-trip and
        // reject pre-envelope blobs
        #[test]
        fn history_batches_round_trip_and_reject_other_versions(
            count in 0usize..8,
            other_version in any::<u32>(),
        ) {
            prop_assume!(![HISTORY_BATCH_V3, HISTORY_BATCH_ENVELOPE_VERSION, PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION].contains(&other_version));
            let batch = events(count);
            let encoded = encode_history_events(&batch).expect("encodes");
            prop_assert_eq!(decode_history_events(run_key(), &encoded).expect("decodes"), batch.clone());

            let restamped = encode(&(other_version, &batch)).expect("restamped encodes");
            let error = decode_history_events(run_key(), &restamped)
                .expect_err("other versions are rejected")
                .downcast::<BlobFormatError>()
                .expect("format error");
            prop_assert_eq!(error.observed, other_version);
        }
    }

    proptest! {
        // Feature: v132-gated-surfaces, Property 6: each batch is written in the oldest layout that holds it, and every layout reads
        // Reset cuts must agree with measuring the encoded batches, including a late promotion.
        #[test]
        fn history_uses_the_oldest_lossless_layout(
            entries in prop::collection::vec(
                (0u8..4, prop::collection::vec(any::<u8>(), 0..32)), 0..16
            ),
            limit in 20usize..400,
            plain in any::<bool>(),
        ) {
            let mut batch = events(entries.len());
            for (event, (flags, bytes)) in batch.iter_mut().zip(entries) {
                if !plain && flags & 1 != 0 {
                    event.event_group_markers = vec![
                        EventGroupMarker::Unset,
                        EventGroupMarker::Label { id: "id".into(), label: Some(Payload::new(bytes)) },
                    ];
                }
                if !plain && flags & 2 != 0 {
                    event.user_metadata = Some(UserMetadata::default());
                }
            }
            let bytes = encode_history_events(&batch).unwrap();
            let (version, _) = postcard::take_from_bytes::<u32>(&bytes).unwrap();
            let previous = [HISTORY_BATCH_ENVELOPE_VERSION, PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION];
            if batch.iter().all(|e| e.event_group_markers.is_empty() && e.user_metadata.is_none()) {
                let fields: Vec<_> = batch.iter().map(|e| (e.event_id, e.happened_at, &e.kind)).collect();
                prop_assert_eq!(version, HISTORY_BATCH_ENVELOPE_VERSION);
                prop_assert_eq!(&bytes, &encode(&(version, &fields)).unwrap());
                let older = encode(&(PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION, &fields)).unwrap();
                prop_assert_eq!(decode_history_events(run_key(), &older).unwrap(), batch.clone());
            } else {
                prop_assert_eq!(version, HISTORY_BATCH_V3);
                let error = envelope_payload("history_batch.events_data", &previous, run_key(), &bytes)
                    .unwrap_err().downcast::<BlobFormatError>().unwrap();
                prop_assert_eq!(error.observed, HISTORY_BATCH_V3);
            }
            prop_assert_eq!(decode_history_events(run_key(), &bytes).unwrap(), batch.clone());
            prop_assert_eq!(history_batch_encoded_len(&batch).unwrap(), bytes.len() as i64);

            let cuts = reset_history_batches(&batch, &vec![None; batch.len()], limit).unwrap();
            let mut start = 0;
            for cut in cuts {
                prop_assert_eq!(cut.start, start);
                let actual = encode_history_events(&batch[cut.clone()]).unwrap();
                prop_assert!(cut.len() == 1 || actual.len() <= limit);
                if cut.end < batch.len() {
                    prop_assert!(encode_history_events(&batch[start..=cut.end]).unwrap().len() > limit);
                }
                start = cut.end;
            }
            prop_assert_eq!(start, batch.len());
        }
    }

    // ---- State extension (activity-heartbeat-time) ----

    fn at(offset_nanos: i64) -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp_nanos(
            1_700_000_000_000_000_000 + i128::from(offset_nanos),
        )
        .expect("in range")
    }

    fn payload(data: &str) -> Payload {
        Payload {
            data: data.as_bytes().to_vec(),
            metadata: BTreeMap::from([("encoding".to_owned(), b"json/plain".to_vec())]),
            external_payloads: Vec::new(),
        }
    }

    /// A payload whose metadata values are text: the same fields in the same
    /// order as [`Payload`], which is how payloads in existing blobs were
    /// written.
    #[derive(Debug, serde::Serialize)]
    struct TextMetadataPayload {
        data: Vec<u8>,
        metadata: BTreeMap<String, String>,
        external_payloads: Vec<tokeira_types::ExternalPayloadDetail>,
    }

    #[test]
    fn a_payload_stored_with_text_metadata_decodes() {
        // `{data: "1", metadata: {"encoding": "json/plain"}}` as postcard wrote
        // it with text metadata values: each value is a length, then its bytes.
        let stored = unhex("01310108656e636f64696e670a6a736f6e2f706c61696e00");
        assert_eq!(decode::<Payload>(&stored).expect("decodes"), payload("1"));
        assert_eq!(encode(&payload("1")).expect("encodes"), stored);
    }

    proptest! {
        // A payload's metadata values are stored byte for byte, UTF-8 or not,
        // and a text value is stored as the bytes text metadata was stored as.
        #[test]
        fn payload_metadata_is_stored_byte_for_byte(
            metadata in proptest::collection::btree_map(
                "[a-z]{1,8}",
                proptest::collection::vec(any::<u8>(), 0..16),
                0..4,
            ),
            text in proptest::collection::btree_map("[a-z]{1,8}", "\\PC{0,8}", 0..4),
            data in proptest::collection::vec(any::<u8>(), 0..16),
        ) {
            let stored = Payload {
                data: data.clone(),
                metadata,
                external_payloads: vec![tokeira_types::ExternalPayloadDetail { size_bytes: 3 }],
            };
            prop_assert_eq!(decode::<Payload>(&encode(&stored).unwrap()).unwrap(), stored);

            let as_text = TextMetadataPayload {
                data: data.clone(),
                metadata: text.clone(),
                external_payloads: Vec::new(),
            };
            let as_bytes = Payload {
                data,
                metadata: text.into_iter().map(|(key, value)| (key, value.into_bytes())).collect(),
                external_payloads: Vec::new(),
            };
            let written = encode(&as_text).unwrap();
            prop_assert_eq!(&encode(&as_bytes).unwrap(), &written);
            prop_assert_eq!(decode::<Payload>(&written).unwrap(), as_bytes);
        }
    }

    /// An activity with every optional field set, so the layout fixture covers
    /// each of them.
    fn activity(activity_id: &str) -> ActivityState {
        ActivityState {
            activity_id: activity_id.to_owned(),
            activity_type: "activity-type".to_owned(),
            schedule_event_id: 5,
            task_queue: TaskQueueName("activity-queue".to_owned()),
            deployment: Some(DeploymentId("deployment".to_owned())),
            build_id: Some(BuildId("build".to_owned())),
            retired_input: Default::default(),
            retired_header: Default::default(),
            attempt: 3,
            retry_policy: Some(RetryPolicy {
                initial_interval: Duration::seconds(1),
                backoff_coefficient: 2.0,
                maximum_interval: Some(Duration::seconds(60)),
                maximum_attempts: 5,
                non_retryable_error_types: vec!["Fatal".to_owned()],
            }),
            schedule_to_close_timeout: Some(Duration::seconds(300)),
            schedule_to_start_timeout: Some(Duration::seconds(30)),
            start_to_close_timeout: Some(Duration::seconds(120)),
            heartbeat_timeout: Some(Duration::seconds(10)),
            scheduled_at: at(0),
            kept_retry_expiration: None,
            current_attempt_scheduled_at: Some(at(2_000_000_000)),
            started_at: Some(at(3_000_000_000)),
            started_event_id: Some(7),
            last_failure: Some(payload("failure")),
            started_identity: Some(WorkerIdentity("worker-a".to_owned())),
            worker_versioning: Default::default(),
            retry_last_worker_identity: Some(WorkerIdentity("worker-b".to_owned())),
            heartbeat_details: Some(Payloads(vec![payload("progress")])),
            cancel_requested: true,
            pause_info: Some(ActivityPauseInfo {
                pause_time: at(4_000_000_000),
                identity: "operator".to_owned(),
                reason: "maintenance".to_owned(),
                rule_id: Some("rule".to_owned()),
            }),
            stamp: 9,
            pause_request_id: String::new(),
            activity_reset: true,
            reset_heartbeats: true,
            priority: Some(Priority {
                priority_key: 2,
                fairness_key: "tenant".to_owned(),
                fairness_weight: 1.5,
            }),
            last_attempt_complete_time: Some(at(1_000_000_000)),
            last_heartbeat_at: None,
        }
    }

    /// A deterministic run holding one fully populated activity, a timer and a
    /// started workflow task.
    pub(super) fn layout_state() -> WorkflowState {
        WorkflowState {
            activity_start_receipts: std::collections::BTreeMap::new(),
            inherited_build_id: None,
            used_worker_deployment_versions: None,
            completed_update_count: 1,
            signal_count: 0,
            outbound: Some(Default::default()),
            run_key: run_key(),
            namespace_id: NamespaceId(Uuid::from_u128(11)),
            workflow_id: WorkflowId("workflow".into()),
            run_id: RunId(Uuid::from_u128(12)),
            workflow_type: WorkflowType("wf".into()),
            task_queue: TaskQueueName("queue".into()),
            deployment: None,
            build_id: None,
            status: ExecutionStatus::Running,
            transition_seq: TransitionSeq(4),
            last_event_id: 7,
            external_payload_count: 0,
            external_payload_size_bytes: 0,
            next_workflow_task_seq: LogicalTaskSeq(2),
            pending_workflow_task: Some(PendingWorkflowTask {
                original_scheduled_at: None,
                advice: Default::default(),
                task_type: WorkflowTaskType::Normal,
                schedule_to_start_deadline: None,
                logical_seq: LogicalTaskSeq(1),
                scheduled_event_id: 2,
                scheduled_at: at(0),
                started_event_id: Some(3),
                started_at: Some(at(500_000_000)),
                attempt: 1,
                target_worker_deployment_version_changed: false,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
            }),
            previous_started_event_id: 3,
            workflow_task_attempt: 1,
            workflow_task_attempts_since_last_success: 0,
            workflow_task_build: None,
            workflow_task_redirect_counter: 0,
            last_workflow_task_problem: None,
            sticky: None,
            pause_info: None,
            cancel_requested: false,
            wft_stamp: 1,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: Some(Duration::hours(1)),
            workflow_run_timeout: Some(Duration::minutes(30)),
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            attempt: 1,
            first_execution_run_id: None,
            original_execution_run_id: None,
            reset_run_id: None,
            parent_run_key: None,
            parent_workflow_id: None,
            parent_run_id: None,
            parent_namespace_id: None,
            parent_namespace_name: None,
            parent_initiated_event_id: 0,
            root_workflow_id: None,
            root_run_id: None,
            last_completion_result: None,
            activities: BTreeMap::from([("activity-a".to_owned(), activity("activity-a"))]),
            timers: BTreeMap::from([(
                "timer-a".to_owned(),
                TimerState {
                    timer_id: "timer-a".to_owned(),
                    started_event_id: 6,
                    fire_at: at(60_000_000_000),
                },
            )]),
            children: Default::default(),
            closed_children_for_describe: None,
            pending_external_signals: Default::default(),
            pending_external_cancels: Default::default(),
            pending_updates: Default::default(),
            admitted_updates: Default::default(),
            history_admitted_updates: Default::default(),
            held_update_callbacks: Default::default(),
            completed_updates: Default::default(),
            pending_nexus_operations: Default::default(),
            versioning_info: None,
            worker_deployment_name: None,
            completion_callbacks: Vec::new(),
            user_metadata: None,
            links: Vec::new(),
            workflow_start_delay: None,
            priority: None,
            started_at: at(0),
            first_run_started_at: None,
            closed_at: None,
            close_result: None,
            close_failure: None,
            request_id_infos: BTreeMap::new(),
            buffered_events: Vec::new(),
            auto_reset_points: Vec::new(),
        }
    }

    /// The envelope, then the state: a blob without an extension.
    fn positional_encoding(state: &WorkflowState) -> Vec<u8> {
        encode(&(WORKFLOW_STATE_ENVELOPE_VERSION, state)).expect("encodes")
    }

    /// Inspect only the frozen positional payload, bypassing every extension.
    /// This is not an old reader: real old readers reject the current envelope.
    fn positional_decode(bytes: &[u8]) -> WorkflowState {
        let (version, rest) = postcard::take_from_bytes::<u32>(bytes).expect("version");
        assert_eq!(version, WORKFLOW_STATE_ENVELOPE_VERSION);
        postcard::from_bytes(rest).expect("state")
    }

    /// The hot-state decoder of the releases before `activity-inputs-from-history`,
    /// which reads its own envelope version only.
    fn previous_release_decode(bytes: &[u8]) -> Result<WorkflowState> {
        let payload = envelope_payload(
            WORKFLOW_STATE_KIND,
            &[PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION],
            run_key(),
            bytes,
        )?;
        Ok(postcard::take_from_bytes::<WorkflowState>(payload)?.0)
    }

    /// What a release before `activity-inputs-from-history` wrote for `activity`
    /// scheduled with `input` and `header`: the same layout, with those in the
    /// retired fields' positions.
    fn previous_activity_bytes(
        activity: &ActivityState,
        input: &Payloads,
        header: &Option<Headers>,
    ) -> Vec<u8> {
        let current = encode(activity).expect("encodes");
        // The fields before the retired ones, in layout order.
        let before = encode(&(
            &activity.activity_id,
            &activity.activity_type,
            activity.schedule_event_id,
            &activity.task_queue,
            &activity.deployment,
            &activity.build_id,
        ))
        .expect("encodes")
        .len();
        assert_eq!(
            current[before..before + 2],
            [0, 0],
            "retired fields write one byte each"
        );
        [
            &current[..before],
            &encode(input).expect("encodes"),
            &encode(header).expect("encodes"),
            &current[before + 2..],
        ]
        .concat()
    }

    /// What a release before `activity-inputs-from-history` wrote for `state` had
    /// its activities been scheduled with `scheduled`'s inputs and headers: the
    /// previous envelope version, the state with those in each activity's retired
    /// fields, then the extension.
    fn previous_release_encoding(
        state: &WorkflowState,
        scheduled: &BTreeMap<String, (Payloads, Option<Headers>)>,
    ) -> Vec<u8> {
        let full = encode(&(PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION, state)).expect("encodes");
        let mut bytes = if state.activities.is_empty() {
            full
        } else {
            let mut without = state.clone();
            without.activities.clear();
            let base =
                encode(&(PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION, &without)).expect("encodes");
            // The two encodings differ only in the activities map, which starts where
            // they first differ: an empty map is one zero byte, and a non-empty one
            // starts with its length.
            let at = base
                .iter()
                .zip(&full)
                .take_while(|(left, right)| left == right)
                .count();
            let map_end = at + full.len() + 1 - base.len();
            let mut map = encode(&state.activities.len()).expect("encodes");
            for (activity_id, activity) in &state.activities {
                let (input, header) = &scheduled[activity_id];
                map.extend(encode(activity_id).expect("encodes"));
                map.extend(previous_activity_bytes(activity, input, header));
            }
            [&full[..at], &map, &full[map_end..]].concat()
        };
        bytes.extend(encode_state_extension(state).expect("encodes"));
        bytes
    }

    /// An input and header for each activity of `state`, from generated values.
    fn scheduled_inputs(
        state: &WorkflowState,
        generated: &[(Vec<u8>, Option<String>)],
    ) -> BTreeMap<String, (Payloads, Option<Headers>)> {
        state
            .activities
            .keys()
            .zip(generated)
            .map(|(activity_id, (input, header))| {
                (
                    activity_id.clone(),
                    (
                        Payloads(vec![Payload::new(input.clone())]),
                        header.as_ref().map(|value| {
                            Headers(BTreeMap::from([("trace".to_owned(), payload(value))]))
                        }),
                    ),
                )
            })
            .collect()
    }

    fn without_times_or_revisions(mut state: WorkflowState) -> WorkflowState {
        if let Some(info) = state.versioning_info.as_mut() {
            info.last_notified_revision = 0;
            info.declined_revision = 0;
        }
        if let Some(task) = state.pending_workflow_task.as_mut() {
            task.target_revision_number = 0;
        }
        for activity in state.activities.values_mut() {
            activity.last_heartbeat_at = None;
        }
        state
    }

    fn heartbeat_section(entries: &[(&str, OffsetDateTime)]) -> ExtensionSection {
        let entries = entries
            .iter()
            .map(|(activity_id, last_heartbeat_at)| ActivityHeartbeat {
                activity_id: (*activity_id).to_owned(),
                last_heartbeat_at: *last_heartbeat_at,
            })
            .collect::<Vec<_>>();
        ExtensionSection {
            tag: ACTIVITY_HEARTBEAT_SECTION,
            payload: postcard::to_allocvec(&entries).expect("encodes"),
        }
    }

    fn with_extension(state: &WorkflowState, extension: &[u8]) -> Vec<u8> {
        let mut bytes = positional_encoding(state);
        bytes.extend_from_slice(extension);
        bytes
    }

    /// Exercise heartbeat times and all three revisions together so section
    /// framing, signed operands and positional compatibility are tested jointly.
    fn arb_state() -> impl Strategy<Value = WorkflowState> {
        let revision = prop_oneof![Just(0i64), 1..=i64::MAX];
        (
            proptest::collection::btree_map(
                "[a-z]{1,8}",
                proptest::option::of(-86_400_000_000_000i64..86_400_000_000_000),
                0..5,
            ),
            revision.clone(),
            revision.clone(),
            prop_oneof![Just(-1i64), revision],
        )
            .prop_map(|(activities, notified, declined, pending)| {
                let mut state = layout_state();
                state.versioning_info = Some(WorkflowVersioningInfo {
                    behavior: VersioningBehavior::Pinned,
                    last_notified_target_version: (notified != 0)
                        .then_some(VersionTarget::Unversioned),
                    last_notified_revision: notified,
                    declined_target_version_upgrade: (declined != 0)
                        .then_some(VersionTarget::Unversioned),
                    declined_revision: declined,
                    ..Default::default()
                });
                state
                    .pending_workflow_task
                    .as_mut()
                    .unwrap()
                    .target_revision_number = pending;
                state.activities = activities
                    .into_iter()
                    .map(|(activity_id, time)| {
                        let mut entry = activity(&activity_id);
                        entry.last_heartbeat_at = time.map(at);
                        (activity_id, entry)
                    })
                    .collect();
                state
            })
    }

    /// One way to make the bytes after a state not a well-formed extension.
    #[derive(Clone, Debug)]
    enum Malformed {
        WrongMagic(u32),
        Truncated(prop::sample::Index),
        Trailing(Vec<u8>),
        RepeatedTag,
        TruncatedHeartbeats(prop::sample::Index),
        OverlongHeartbeats(u8),
        ActivityListedTwice,
    }

    fn arb_malformed() -> impl Strategy<Value = Malformed> {
        prop_oneof![
            any::<u32>()
                .prop_filter("not the magic", |magic| *magic
                    != WORKFLOW_STATE_EXTENSION_MAGIC)
                .prop_map(Malformed::WrongMagic),
            any::<prop::sample::Index>().prop_map(Malformed::Truncated),
            prop::collection::vec(any::<u8>(), 1..8).prop_map(Malformed::Trailing),
            Just(Malformed::RepeatedTag),
            any::<prop::sample::Index>().prop_map(Malformed::TruncatedHeartbeats),
            any::<u8>().prop_map(Malformed::OverlongHeartbeats),
            Just(Malformed::ActivityListedTwice),
        ]
    }

    fn malformed_extension(malformed: &Malformed) -> Vec<u8> {
        let valid = heartbeat_section(&[("activity-a", at(5))]);
        let framed = |magic: u32, sections: &[ExtensionSection]| {
            postcard::to_allocvec(&(magic, sections)).expect("encodes")
        };
        match malformed {
            Malformed::WrongMagic(magic) => framed(*magic, std::slice::from_ref(&valid)),
            Malformed::Truncated(cut) => {
                let full = framed(WORKFLOW_STATE_EXTENSION_MAGIC, std::slice::from_ref(&valid));
                // A non-empty proper prefix: empty bytes mean "no extension".
                full[..1 + cut.index(full.len() - 1)].to_vec()
            }
            Malformed::Trailing(extra) => {
                let mut bytes =
                    framed(WORKFLOW_STATE_EXTENSION_MAGIC, std::slice::from_ref(&valid));
                bytes.extend_from_slice(extra);
                bytes
            }
            Malformed::RepeatedTag => framed(
                WORKFLOW_STATE_EXTENSION_MAGIC,
                &[valid.clone(), valid.clone()],
            ),
            Malformed::TruncatedHeartbeats(cut) => {
                let mut section = valid.clone();
                section.payload.truncate(cut.index(section.payload.len()));
                framed(WORKFLOW_STATE_EXTENSION_MAGIC, &[section])
            }
            Malformed::OverlongHeartbeats(extra) => {
                let mut section = valid.clone();
                section.payload.push(*extra);
                framed(WORKFLOW_STATE_EXTENSION_MAGIC, &[section])
            }
            Malformed::ActivityListedTwice => framed(
                WORKFLOW_STATE_EXTENSION_MAGIC,
                &[heartbeat_section(&[
                    ("activity-a", at(5)),
                    ("activity-a", at(6)),
                ])],
            ),
        }
    }

    // The State_Layout as this release writes it for `layout_state()`. A change to
    // `WorkflowState`'s positional layout changes these bytes, and must take a new
    // envelope version (activity-heartbeat-time, Requirement 1.11).
    const FROZEN_LAYOUT_HEX: &str = concat!(
        "b2aeada20510000000000000000000000000000000071000000000000000000000000000",
        "00000b08776f726b666c6f77100000000000000000000000000000000c02776605717565",
        "75650000000000040e00000102010104ce1fbe02160d1400000000010601ce1fbe02160d",
        "1480cab5ee010000000100000000000000000601000000000001000001a0380001901c00",
        "14000001000000000000000000000000010a61637469766974792d610a61637469766974",
        "792d610d61637469766974792d747970650a0e61637469766974792d7175657565010a64",
        "65706c6f796d656e7401056275696c640000030102000000000000000040017800050105",
        "466174616c01d80400013c0001f00100011400ce1fbe02160d140000000001ce1fbe0216",
        "0d160000000001ce1fbe02160d1700000000010e01076661696c7572650108656e636f64",
        "696e670a6a736f6e2f706c61696e000108776f726b65722d610108776f726b65722d6201",
        "010870726f67726573730108656e636f64696e670a6a736f6e2f706c61696e000101ce1f",
        "be02160d1800000000086f70657261746f720b6d61696e74656e616e6365010472756c65",
        "09010101040674656e616e740000c03f01ce1fbe02160d1500000000010774696d65722d",
        "610774696d65722d610cce1fbe02160e14000000000000000000000000000000ce1fbe02",
        "160d140000000000000000000000",
    );

    // The State_Layout as Tokeira 0.2.0–0.5.1 and every release before
    // `activity-inputs-from-history` write it for `layout_state()`, whose activity
    // was scheduled with the input `"input"` and a `trace` header. Those releases
    // wrote these bytes; they differ from `FROZEN_LAYOUT_HEX` only in the envelope
    // version and in the input and header, where this release writes one empty
    // byte each.
    const PREVIOUS_LAYOUT_HEX: &str = concat!(
        "d3aeada20510000000000000000000000000000000071000000000000000000000000000",
        "00000b08776f726b666c6f77100000000000000000000000000000000c02776605717565",
        "75650000000000040e00000102010104ce1fbe02160d1400000000010601ce1fbe02160d",
        "1480cab5ee010000000100000000000000000601000000000001000001a0380001901c00",
        "14000001000000000000000000000000010a61637469766974792d610a61637469766974",
        "792d610d61637469766974792d747970650a0e61637469766974792d7175657565010a64",
        "65706c6f796d656e7401056275696c640105696e7075740108656e636f64696e670a6a73",
        "6f6e2f706c61696e000101057472616365066865616465720108656e636f64696e670a6a",
        "736f6e2f706c61696e00030102000000000000000040017800050105466174616c01d804",
        "00013c0001f00100011400ce1fbe02160d140000000001ce1fbe02160d160000000001ce",
        "1fbe02160d1700000000010e01076661696c7572650108656e636f64696e670a6a736f6e",
        "2f706c61696e000108776f726b65722d610108776f726b65722d6201010870726f677265",
        "73730108656e636f64696e670a6a736f6e2f706c61696e000101ce1fbe02160d18000000",
        "00086f70657261746f720b6d61696e74656e616e6365010472756c650901010104067465",
        "6e616e740000c03f01ce1fbe02160d1500000000010774696d65722d610774696d65722d",
        "610cce1fbe02160e14000000000000000000000000000000ce1fbe02160d140000000000",
        "000000000000",
    );

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    pub(super) fn unhex(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex"))
            .collect()
    }

    // Optional section 8 for layout_state(): logical sequence 1, origin at(0).
    // Together with FROZEN_LAYOUT_HEX these are immutable legacy/new fixtures.
    const FROZEN_WFT_HEARTBEAT_EXTENSION_HEX: &str = "d8aeada20501080c01ce1fbe02160d1400000000";

    #[test]
    fn workflow_task_heartbeat_frozen_bytes_and_roundtrip() {
        let legacy = unhex(FROZEN_LAYOUT_HEX);
        let old = decode_workflow_state(run_key(), &legacy).unwrap();
        assert_eq!(
            old.pending_workflow_task
                .as_ref()
                .unwrap()
                .original_scheduled_at,
            None
        );
        let mut bytes = legacy.clone();
        bytes.extend(unhex(FROZEN_WFT_HEARTBEAT_EXTENSION_HEX));
        let mut expected = old.clone();
        expected
            .pending_workflow_task
            .as_mut()
            .unwrap()
            .original_scheduled_at = Some(at(0));
        assert_eq!(decode_workflow_state(run_key(), &bytes).unwrap(), expected);
        assert_eq!(
            hex(&encode_state_extension(&expected).unwrap()),
            FROZEN_WFT_HEARTBEAT_EXTENSION_HEX
        );
        // Legacy outbound metadata is prepared before any current-envelope write.
        expected.outbound = Some(Default::default());
        assert_eq!(
            decode_workflow_state(run_key(), &encode_workflow_state(&expected).unwrap()).unwrap(),
            expected
        );
        // An older positional reader ignores the extension and keeps its legacy policy.
        let (_, older): (u32, WorkflowState) = decode(&bytes).unwrap();
        assert_eq!(
            older.pending_workflow_task.unwrap().original_scheduled_at,
            None
        );
    }

    #[test]
    fn workflow_task_heartbeat_section_rejects_corruption_and_wrong_incarnation() {
        for payload in [vec![], vec![0xff], encode(&(2u64, at(0))).unwrap(), {
            let mut bytes = encode(&(1u64, at(0))).unwrap();
            bytes.push(0);
            bytes
        }] {
            let bytes = encode_extension(
                WORKFLOW_STATE_EXTENSION_MAGIC,
                &[ExtensionSection {
                    tag: WORKFLOW_TASK_ORIGINAL_SCHEDULE_SECTION,
                    payload,
                }],
            )
            .unwrap();
            assert!(apply_state_extension(&mut layout_state(), &bytes).is_err());
        }
        let mut no_task = layout_state();
        no_task.pending_workflow_task = None;
        assert!(
            apply_state_extension(&mut no_task, &unhex(FROZEN_WFT_HEARTBEAT_EXTENSION_HEX))
                .is_err()
        );
    }

    #[test]
    fn workflow_state_layout_is_frozen() {
        let state = layout_state();
        let encoded = encode_workflow_state(&state).expect("encodes");
        assert_eq!(
            hex(&encode(&(PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION, &state)).unwrap()),
            FROZEN_LAYOUT_HEX
        );
        assert_eq!(encoded, positional_encoding(&state));
        assert_eq!(
            decode_workflow_state(run_key(), &encoded).expect("decodes"),
            state
        );
    }

    /// The input and header `layout_state()`'s activity was scheduled with in
    /// `PREVIOUS_LAYOUT_HEX`.
    fn layout_inputs() -> BTreeMap<String, (Payloads, Option<Headers>)> {
        BTreeMap::from([(
            "activity-a".to_owned(),
            (
                Payloads(vec![payload("input")]),
                Some(Headers(BTreeMap::from([(
                    "trace".to_owned(),
                    payload("header"),
                )]))),
            ),
        )])
    }

    #[test]
    fn a_state_the_previous_release_wrote_decodes_without_its_inputs() {
        let previous = unhex(PREVIOUS_LAYOUT_HEX);
        // The helper the properties build previous-release states with writes
        // exactly what that release wrote.
        assert_eq!(
            previous_release_encoding(&layout_state(), &layout_inputs()),
            previous
        );
        let decoded = decode_workflow_state(run_key(), &previous).expect("decodes");
        let mut expected = layout_state();
        expected.outbound = None;
        assert_eq!(decoded, expected);
        // Reading a legacy row is allowed for checked cutover, but an ordinary
        // write cannot silently turn unknown child identities into an empty set.
        assert!(encode_workflow_state(&decoded).is_err());
    }

    #[test]
    fn the_previous_release_refuses_this_releases_state() {
        let encoded = encode_workflow_state(&layout_state()).expect("encodes");
        let error = previous_release_decode(&encoded)
            .expect_err("the previous release reads its own version only")
            .downcast::<BlobFormatError>()
            .expect("a format error, not a decoded state");
        assert_eq!(error.observed, WORKFLOW_STATE_ENVELOPE_VERSION);
        assert!(error.to_string().contains("newer Tokeira release"));
        assert!(previous_release_decode(&unhex(PREVIOUS_LAYOUT_HEX)).is_ok());
    }

    proptest! {
        // Feature: activity-inputs-from-history, Property 5: This release reads the
        // previous release's data, and the previous release refuses this release's
        // state
        #[test]
        fn property_previous_release_states_read_and_new_states_are_refused(
            state in arb_state(),
            generated in prop::collection::vec(
                (
                    prop::collection::vec(any::<u8>(), 0..64),
                    prop::option::of("[a-z]{1,8}"),
                ),
                5,
            ),
        ) {
            let scheduled = scheduled_inputs(&state, &generated);
            let previous = previous_release_encoding(&state, &scheduled);
            let decoded = decode_workflow_state(run_key(), &previous).expect("decodes");
            let mut expected = state.clone();
            expected.outbound = None;
            prop_assert_eq!(&decoded, &expected);
            prop_assert!(encode_workflow_state(&decoded).is_err());
            let mut prepared = decoded;
            prepared.outbound = Some(Default::default());
            let written = encode_workflow_state(&prepared).expect("encodes");
            prop_assert_eq!(&written, &encode_workflow_state(&state).expect("encodes"));
            let refused = previous_release_decode(&written)
                .expect_err("the previous release refuses it")
                .downcast::<BlobFormatError>()
                .expect("a format error");
            prop_assert_eq!(refused.observed, WORKFLOW_STATE_ENVELOPE_VERSION);
        }

        // Feature: activity-inputs-from-history, Property 5: This release reads the
        // previous release's data, and the previous release refuses this release's
        // state
        #[test]
        fn property_previous_release_backlog_entries_read(
            activity_id in "[a-z]{1,8}",
            input in prop::collection::vec(any::<u8>(), 0..256),
            schedule_event_id in 1i64..1_000,
            attempt in 1u32..10,
            dispatch_revision in 0i64..10,
            stamp in 0u64..10,
            logical_seq in any::<u64>(),
        ) {
            let entry = |input: Payloads| {
                encode_backlog_payload_as_previous_release(
                    PreviousBacklogPayload::Activity {
                        activity_id: activity_id.clone(),
                        input,
                        schedule_event_id,
                        attempt,
                        dispatch_revision,
                        stamp,
                    },
                    None,
                )
                .expect("encodes")
            };
            let expected = BacklogPayload::Activity {
                activity_id: activity_id.clone(),
                retired_input: Default::default(),
                schedule_event_id,
                attempt,
                dispatch_revision,
                stamp,
            };
            let previous = entry(Payloads(vec![Payload::new(input)]));
            prop_assert_eq!(
                decode_backlog_payload(&previous).expect("decodes"),
                (expected.clone(), None)
            );
            // A new entry is what the previous release wrote for an empty input, so
            // both releases read it under the same envelope version.
            prop_assert_eq!(
                encode_backlog_payload(&expected, None).expect("encodes"),
                entry(Payloads::default())
            );
            let workflow = encode_backlog_payload_as_previous_release(
                PreviousBacklogPayload::Workflow {
                    logical_seq: LogicalTaskSeq(logical_seq),
                },
                None,
            )
            .expect("encodes");
            prop_assert_eq!(
                decode_backlog_payload(&workflow).expect("decodes"),
                (
                    BacklogPayload::Workflow {
                        logical_seq: LogicalTaskSeq(logical_seq),
                    },
                    None
                )
            );
        }

        // Feature: activity-inputs-from-history: the measure (criterion 2.8)
        #[test]
        fn property_the_measure_counts_no_input_or_header(
            state in arb_state(),
            generated in prop::collection::vec(
                (
                    prop::collection::vec(any::<u8>(), 0..64),
                    prop::option::of("[a-z]{1,8}"),
                ),
                5,
            ),
        ) {
            let encoded = encode_workflow_state(&state).expect("encodes").len();
            let measured = measured_state_len(encoded, &state).expect("measures");
            prop_assert_eq!(measured, encoded - 2 * state.activities.len());
            // The previous measure left out each input but counted each header, so
            // a run's measure falls by exactly its activities' encoded headers.
            let scheduled = scheduled_inputs(&state, &generated);
            let previous = previous_release_encoding(&state, &scheduled);
            let inputs: usize = scheduled
                .values()
                .map(|(input, _)| encode(input).expect("encodes").len())
                .sum();
            let headers: usize = scheduled
                .values()
                .map(|(_, header)| encode(header).expect("encodes").len())
                .sum();
            prop_assert_eq!(previous.len() - inputs - measured, headers);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: projection-accumulator, Property 5: extension compatibility
        // Readiness and verbatim values round-trip independently of positional bytes.
        #[test]
        fn projection_accumulator_extension_compatibility(
            versions in prop::option::of(prop::collection::vec("[ab]{0,6}", 0..16)),
            heartbeat in any::<bool>(),
            unknown in prop::collection::vec(any::<u8>(), 0..16),
        ) {
            let mut state = layout_state();
            let positional = positional_encoding(&state);
            prop_assert_eq!(hex(&encode(&(PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION, &state)).unwrap()), FROZEN_LAYOUT_HEX);
            state.used_worker_deployment_versions = versions.clone();
            if heartbeat {
                state.activities.get_mut("activity-a").unwrap().last_heartbeat_at = Some(at(7));
            }
            let bytes = encode_workflow_state(&state).unwrap();
            prop_assert!(bytes.starts_with(&positional));
            prop_assert_eq!(decode_workflow_state(run_key(), &bytes).unwrap(), state.clone());
            prop_assert_eq!(positional_decode(&bytes).used_worker_deployment_versions, None);
            let extension = encode_state_extension(&state).unwrap();
            let mut sections = if extension.is_empty() { Vec::new() } else {
                decode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &extension).unwrap()
            };
            prop_assert!(sections.windows(2).all(|pair| pair[0].tag < pair[1].tag));
            if let Some(values) = versions {
                let payload = &sections.iter().find(|section| section.tag == USED_WORKER_DEPLOYMENT_VERSIONS_SECTION).unwrap().payload;
                prop_assert_eq!(payload, &postcard::to_allocvec(&values).unwrap());
            }
            sections.push(ExtensionSection { tag: 99, payload: unknown });
            let extended = with_extension(&state, &encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &sections).unwrap());
            prop_assert_eq!(decode_workflow_state(run_key(), &extended).unwrap(), state.clone());

            let valid = ExtensionSection {
                tag: USED_WORKER_DEPLOYMENT_VERSIONS_SECTION,
                payload: postcard::to_allocvec(&state.used_worker_deployment_versions.clone().unwrap_or_default()).unwrap(),
            };
            let mut trailing = valid.clone();
            trailing.payload.push(0);
            let mut truncated = valid.clone();
            truncated.payload.pop();
            for bad_sections in [vec![trailing], vec![truncated], vec![valid.clone(), valid.clone()]] {
                let bad = with_extension(&state, &encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &bad_sections).unwrap());
                prop_assert!(decode_workflow_state(run_key(), &bad).unwrap_err().downcast::<StateExtensionError>().is_ok());
            }
            let framed = encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, std::slice::from_ref(&valid)).unwrap();
            let bad_magic = encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC + 1, &[valid]).unwrap();
            for bad_frame in [bad_magic, framed[..framed.len()-1].to_vec()] {
                prop_assert!(decode_workflow_state(run_key(), &with_extension(&state, &bad_frame)).is_err());
            }
        }
    }

    #[test]
    fn pauses_without_the_section_load_with_empty_ids() {
        let state = layout_state();
        let loaded = decode_workflow_state(run_key(), &positional_encoding(&state)).unwrap();
        assert!(!loaded.activities.is_empty());
        assert!(
            loaded
                .activities
                .values()
                .all(|a| a.pause_info.is_some() && a.pause_request_id.is_empty())
        );
    }

    #[test]
    fn activity_retry_expirations_keep_the_positional_layout_and_skip_unknown_tags() {
        let old = decode_workflow_state(run_key(), &unhex(FROZEN_LAYOUT_HEX)).unwrap();
        assert_eq!(old.activities["activity-a"].kept_retry_expiration, None);
        assert_eq!(
            old.activities["activity-a"].retry_expiration(),
            Some(at(0) + Duration::seconds(300))
        );
        let mut state = layout_state();
        state.activities.insert("b".into(), activity("b"));
        state.activities.insert("c".into(), activity("c"));
        let previous = state.clone();
        let plain = positional_encoding(&state);
        assert_eq!(encode_workflow_state(&state).unwrap(), plain);
        let decoded = decode_workflow_state(run_key(), &plain).unwrap();
        assert_eq!(
            decoded.activities["activity-a"].retry_expiration(),
            Some(at(0) + Duration::seconds(300))
        );
        state
            .activities
            .get_mut("activity-a")
            .unwrap()
            .kept_retry_expiration = Some(Some(at(17)));
        state.activities.get_mut("c").unwrap().kept_retry_expiration = Some(None);
        let bytes = encode_workflow_state(&state).unwrap();
        assert!(bytes.starts_with(&plain));
        let decoded = decode_workflow_state(run_key(), &bytes).unwrap();
        assert_eq!(decoded, state);
        let mut sections =
            decode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &bytes[plain.len()..]).unwrap();
        assert_eq!(sections.len(), 1);
        assert_eq!(sections[0].tag, 16);
        assert_eq!(
            sections[0].payload,
            encode(&vec![("activity-a", 5i64, Some(at(17))), ("c", 5, None)]).unwrap()
        );
        sections[0].tag = u32::MAX;
        let unknown = encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &sections).unwrap();
        let old = decode_workflow_state(run_key(), &with_extension(&state, &unknown)).unwrap();
        assert_eq!(old, previous);
        assert_eq!(encode_workflow_state(&old).unwrap(), plain);
    }

    #[test]
    fn unusable_activity_retry_expirations_refuse_the_run() {
        let mut state = layout_state();
        state.activities.insert("b".into(), activity("b"));
        let entry = ("activity-a", 5i64, Some(at(17)));
        let valid = encode(&vec![entry]).unwrap();
        for payload in [
            vec![0],
            valid[..valid.len() - 1].to_vec(),
            [valid, vec![0]].concat(),
            encode(&vec![entry, entry]).unwrap(),
            encode(&vec![("b", 5i64, None), entry]).unwrap(),
            encode(&vec![("missing", 5i64, Some(at(17)))]).unwrap(),
            encode(&vec![("activity-a", 6i64, Some(at(17)))]).unwrap(),
        ] {
            let extension = encode_extension(
                WORKFLOW_STATE_EXTENSION_MAGIC,
                &[ExtensionSection { tag: 16, payload }],
            )
            .unwrap();
            let result = decode_workflow_state(run_key(), &with_extension(&state, &extension));
            assert!(result.unwrap_err().is::<StateExtensionError>());
        }
    }

    #[test]
    fn reader_without_pause_ids_skips_the_section() {
        let mut state = layout_state();
        state.signal_count = 42;
        let previous = state.clone();
        state
            .activities
            .get_mut("activity-a")
            .unwrap()
            .pause_request_id = "id".into();
        let bytes = encode_workflow_state(&state).unwrap();
        let (_, extension) = postcard::take_from_bytes::<(u32, WorkflowState)>(&bytes).unwrap();
        let mut sections = decode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, extension).unwrap();
        let pauses = sections.last_mut().unwrap();
        assert_eq!(pauses.tag, 9);
        assert_eq!(pauses.payload, b"\x01\x0aactivity-a\x02id");
        // Relabel just this tag so the full decoder takes the same unknown-tag
        // path as a reader that knows only sections 1 through 8.
        pauses.tag = u32::MAX;
        let unknown = encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &sections).unwrap();
        let old = decode_workflow_state(run_key(), &with_extension(&state, &unknown)).unwrap();
        assert_eq!(old, previous);
        let rewritten = encode_workflow_state(&old).unwrap();
        assert_eq!(
            decode_workflow_state(run_key(), &rewritten).unwrap(),
            previous
        );
    }

    proptest! {
        // Feature: v132-standalone-activities, Property 14: the pause request id survives a store round trip
        // The positional state carries no ownership, even when the extension does.
        #[test]
        fn pause_ids_round_trip(entries in prop::collection::vec((any::<bool>(), "[a-z0-9]{0,12}"),0..12)) {
            let mut state = layout_state();
            state.activities.clear();
            for (index, (paused, id)) in entries.into_iter().enumerate() {
                let key = index.to_string();
                let mut a = activity(&key);
                if paused {
                    a.pause_request_id = id;
                } else {
                    a.pause_info = None;
                }
                state.activities.insert(key,a);
            }
            let encoded = encode_workflow_state(&state).unwrap();
            prop_assert_eq!(decode_workflow_state(run_key(),&encoded).unwrap(),state.clone());
            let plain = positional_encoding(&state);
            for a in state.activities.values_mut() { a.pause_request_id.clear(); }
            prop_assert_eq!(decode_workflow_state(run_key(),&plain).unwrap(),state);
        }
    }

    #[test]
    fn heartbeat_time_travels_in_the_extension_only() {
        let mut state = layout_state();
        let plain = encode_workflow_state(&state).expect("encodes");
        state
            .activities
            .get_mut("activity-a")
            .expect("activity")
            .last_heartbeat_at = Some(at(7));
        let extended = encode_workflow_state(&state).expect("encodes");
        // The state's bytes are unchanged; the time follows them.
        assert_eq!(&extended[..plain.len()], plain.as_slice());
        let extension = encode_extension(
            WORKFLOW_STATE_EXTENSION_MAGIC,
            &[heartbeat_section(&[("activity-a", at(7))])],
        )
        .expect("encodes");
        assert_eq!(&extended[plain.len()..], extension.as_slice());
    }

    #[test]
    fn signal_count_follows_the_heartbeat_section() {
        let mut state = layout_state();
        let plain = encode_workflow_state(&state).expect("encodes");
        state
            .activities
            .get_mut("activity-a")
            .expect("activity")
            .last_heartbeat_at = Some(at(7));
        state.signal_count = 10_000;
        let extended = encode_workflow_state(&state).expect("encodes");
        // The state's bytes are unchanged; the sections follow in ascending tag
        // order, the count as a postcard u64.
        assert_eq!(&extended[..plain.len()], plain.as_slice());
        let extension = encode_extension(
            WORKFLOW_STATE_EXTENSION_MAGIC,
            &[
                heartbeat_section(&[("activity-a", at(7))]),
                ExtensionSection {
                    tag: SIGNAL_COUNT_SECTION,
                    payload: postcard::to_allocvec(&10_000u64).expect("encodes"),
                },
            ],
        )
        .expect("encodes");
        assert_eq!(&extended[plain.len()..], extension.as_slice());
    }

    #[test]
    fn a_state_stored_without_the_count_counts_from_zero() {
        let mut state = layout_state();
        state.signal_count = 9_999;
        let stored = positional_encoding(&state);
        assert_eq!(
            decode_workflow_state(run_key(), &stored)
                .expect("decodes")
                .signal_count,
            0
        );
    }

    #[test]
    fn an_undecodable_signal_count_section_is_refused() {
        for payload in [Vec::new(), vec![0xff; 11], vec![1, 2]] {
            let extension = encode_extension(
                WORKFLOW_STATE_EXTENSION_MAGIC,
                &[ExtensionSection {
                    tag: SIGNAL_COUNT_SECTION,
                    payload,
                }],
            )
            .expect("encodes");
            let error =
                decode_workflow_state(run_key(), &with_extension(&layout_state(), &extension))
                    .expect_err("a malformed count is refused")
                    .downcast::<StateExtensionError>()
                    .expect("an extension error");
            assert_eq!(error.defect, "undecodable signal count section");
        }
    }

    fn update_ids(ids: &[&str]) -> Vec<u8> {
        postcard::to_allocvec(&ids.iter().map(|id| (*id).to_owned()).collect::<Vec<_>>())
            .expect("encodes")
    }

    #[test]
    fn history_admitted_updates_follow_the_signal_count() {
        let mut state = layout_state();
        state.signal_count = 3;
        state.admitted_updates = ["update-b", "update-a", "held"].map(String::from).into();
        state.history_admitted_updates = ["update-b", "update-a"].map(String::from).into();
        let encoded = encode_workflow_state(&state).expect("encodes");
        // The state's own bytes are unchanged; the ids follow the count in
        // ascending order, as a postcard Vec<String>.
        let positional = positional_encoding(&state);
        assert_eq!(&encoded[..positional.len()], positional.as_slice());
        let extension = encode_extension(
            WORKFLOW_STATE_EXTENSION_MAGIC,
            &[
                ExtensionSection {
                    tag: SIGNAL_COUNT_SECTION,
                    payload: postcard::to_allocvec(&3u64).expect("encodes"),
                },
                ExtensionSection {
                    tag: HISTORY_ADMITTED_UPDATES_SECTION,
                    payload: update_ids(&["update-a", "update-b"]),
                },
            ],
        )
        .expect("encodes");
        assert_eq!(&encoded[positional.len()..], extension.as_slice());
        assert_eq!(
            decode_workflow_state(run_key(), &encoded).expect("decodes"),
            state
        );
    }

    #[test]
    fn a_state_stored_without_history_admitted_updates_holds_none() {
        let mut state = layout_state();
        state.admitted_updates = ["reapplied"].map(String::from).into();
        state.history_admitted_updates = ["reapplied"].map(String::from).into();
        let decoded =
            decode_workflow_state(run_key(), &positional_encoding(&state)).expect("decodes");
        assert!(decoded.history_admitted_updates.is_empty());
        assert_eq!(decoded.admitted_updates, state.admitted_updates);
    }

    #[test]
    fn a_history_admitted_update_the_state_does_not_hold_is_skipped() {
        let mut state = layout_state();
        state.admitted_updates = ["held"].map(String::from).into();
        let extension = encode_extension(
            WORKFLOW_STATE_EXTENSION_MAGIC,
            &[ExtensionSection {
                tag: HISTORY_ADMITTED_UPDATES_SECTION,
                payload: update_ids(&["ghost", "held"]),
            }],
        )
        .expect("encodes");
        let decoded =
            decode_workflow_state(run_key(), &with_extension(&state, &extension)).expect("decodes");
        assert_eq!(
            decoded.history_admitted_updates,
            ["held"].map(String::from).into()
        );
    }

    #[test]
    fn malformed_history_admitted_updates_are_refused() {
        for (payload, defect) in [
            (
                vec![0xff; 3],
                "undecodable history-admitted updates section",
            ),
            (
                update_ids(&["update-b", "update-a"]),
                "history-admitted updates out of order or listed twice",
            ),
            (
                update_ids(&["update-a", "update-a"]),
                "history-admitted updates out of order or listed twice",
            ),
        ] {
            let extension = encode_extension(
                WORKFLOW_STATE_EXTENSION_MAGIC,
                &[ExtensionSection {
                    tag: HISTORY_ADMITTED_UPDATES_SECTION,
                    payload,
                }],
            )
            .expect("encodes");
            let error =
                decode_workflow_state(run_key(), &with_extension(&layout_state(), &extension))
                    .expect_err("a malformed section is refused")
                    .downcast::<StateExtensionError>()
                    .expect("an extension error");
            assert_eq!(error.defect, defect);
        }
    }

    #[test]
    fn completed_updates_follow_the_history_admitted_updates() {
        let mut state = layout_state();
        state.admitted_updates = ["reapplied"].map(String::from).into();
        state.history_admitted_updates = ["reapplied"].map(String::from).into();
        state.completed_updates = ["update-b", "update-a"].map(String::from).into();
        let encoded = encode_workflow_state(&state).expect("encodes");
        // The state's own bytes are unchanged; the ids follow in ascending order,
        // as a postcard Vec<String>.
        let positional = positional_encoding(&state);
        assert_eq!(&encoded[..positional.len()], positional.as_slice());
        let extension = encode_extension(
            WORKFLOW_STATE_EXTENSION_MAGIC,
            &[
                ExtensionSection {
                    tag: HISTORY_ADMITTED_UPDATES_SECTION,
                    payload: update_ids(&["reapplied"]),
                },
                ExtensionSection {
                    tag: COMPLETED_UPDATES_SECTION,
                    payload: update_ids(&["update-a", "update-b"]),
                },
            ],
        )
        .expect("encodes");
        assert_eq!(&encoded[positional.len()..], extension.as_slice());
        assert_eq!(
            decode_workflow_state(run_key(), &encoded).expect("decodes"),
            state
        );
    }

    #[test]
    fn a_state_with_no_completed_update_writes_no_section() {
        let state = layout_state();
        assert!(state.completed_updates.is_empty());
        assert_eq!(
            encode_workflow_state(&state).expect("encodes"),
            positional_encoding(&state)
        );
    }

    #[test]
    fn malformed_completed_updates_are_refused() {
        for (payload, defect) in [
            (vec![0xff; 3], "undecodable completed updates section"),
            (
                update_ids(&["update-b", "update-a"]),
                "completed updates out of order or listed twice",
            ),
            (
                update_ids(&["update-a", "update-a"]),
                "completed updates out of order or listed twice",
            ),
        ] {
            let extension = encode_extension(
                WORKFLOW_STATE_EXTENSION_MAGIC,
                &[ExtensionSection {
                    tag: COMPLETED_UPDATES_SECTION,
                    payload,
                }],
            )
            .expect("encodes");
            let error =
                decode_workflow_state(run_key(), &with_extension(&layout_state(), &extension))
                    .expect_err("a malformed section is refused")
                    .downcast::<StateExtensionError>()
                    .expect("an extension error");
            assert_eq!(error.defect, defect);
        }
    }

    /// Only an open run with completions and no ids lacks them: one whose state
    /// an earlier release wrote.
    #[test]
    fn completed_updates_are_missing_only_from_an_open_run_with_completions() {
        for (status, count, ids, missing) in [
            (ExecutionStatus::Running, 2, false, true),
            (ExecutionStatus::Paused, 1, false, true),
            (ExecutionStatus::Running, 0, false, false),
            (ExecutionStatus::Running, 2, true, false),
            (ExecutionStatus::Completed, 2, false, false),
        ] {
            let mut state = layout_state();
            state.status = status;
            state.completed_update_count = count;
            if ids {
                state.completed_updates = ["update-a"].map(String::from).into();
            }
            assert_eq!(
                completed_updates_missing(&state),
                missing,
                "{status:?}, {count} completed, ids {ids}"
            );
        }
    }

    #[test]
    fn malformed_extension_error_names_the_blob_and_run() {
        let error =
            decode_workflow_state(run_key(), &with_extension(&layout_state(), &[0xff, 0x01]))
                .expect_err("garbage after the state is refused")
                .downcast::<StateExtensionError>()
                .expect("an extension error");
        assert_eq!(error.kind, "workflow_hot.state_data");
        assert_eq!(error.run_key, run_key());
        let message = error.to_string();
        assert!(message.contains("workflow_hot.state_data"));
        assert!(message.contains(&run_key().0.to_string()));
    }

    proptest! {
        // Feature: activity-heartbeat-time, Property 1: Hot-state blobs round-trip
        // with their times
        #[test]
        fn property_hot_state_blobs_round_trip_with_their_times(state in arb_state()) {
            let encoded = encode_workflow_state(&state).expect("encodes");
            prop_assert_eq!(decode_workflow_state(run_key(), &encoded).expect("decodes"), state);
        }

        // Feature: activity-heartbeat-time, Property 2: Without times, the bytes are
        // unchanged
        #[test]
        fn property_without_times_the_bytes_are_unchanged(state in arb_state()) {
            let state = without_times_or_revisions(state);
            let encoded = encode_workflow_state(&state).expect("encodes");
            prop_assert_eq!(&encoded, &positional_encoding(&state));
            prop_assert_eq!(decode_workflow_state(run_key(), &encoded).expect("decodes"), state);
        }

        // Feature: activity-heartbeat-time, Property 3: The positional layout is
        // unchanged; only a reader accepting the current envelope may use it.
        #[test]
        fn property_positional_payload_is_unchanged(state in arb_state()) {
            let encoded = encode_workflow_state(&state).expect("encodes");
            let mut positional = without_times_or_revisions(state);
            positional.outbound = None;
            prop_assert_eq!(positional_decode(&encoded), positional);
        }

        // Feature: signal-update-limits, Property 3: The stored count round-trips
        #[test]
        fn property_signal_counts_round_trip(state in arb_state(), count in any::<u64>()) {
            let mut state = state;
            state.signal_count = count;
            let encoded = encode_workflow_state(&state).expect("encodes");
            prop_assert_eq!(decode_workflow_state(run_key(), &encoded).expect("decodes"), state.clone());
            // A reader without the count sees the state as having recorded none.
            let mut without_count = without_times_or_revisions(state);
            without_count.signal_count = 0;
            without_count.outbound = None;
            prop_assert_eq!(positional_decode(&encoded), without_count);
        }

        // Feature: admitted-updates-after-restart, Property 5: History admission is stored
        #[test]
        fn property_history_admission_is_stored(
            state in arb_state(),
            held in proptest::collection::btree_set("[a-z]{1,6}", 0..4),
            history in proptest::collection::btree_set("[A-Z]{1,6}", 0..4),
        ) {
            let mut state = state;
            state.admitted_updates = held.iter().chain(&history).cloned().collect();
            state.history_admitted_updates = history.clone();
            let encoded = encode_workflow_state(&state).expect("encodes");
            prop_assert_eq!(
                decode_workflow_state(run_key(), &encoded).expect("decodes"),
                state.clone()
            );
            // The section is written exactly when the run holds such an update,
            // so any other state encodes as before the set existed.
            let extension = &encoded[positional_encoding(&state).len()..];
            let written = !extension.is_empty()
                && decode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, extension)
                    .expect("frames")
                    .iter()
                    .any(|section| section.tag == HISTORY_ADMITTED_UPDATES_SECTION);
            prop_assert_eq!(written, !history.is_empty());
            // A reader without the section sees the run holding none.
            let mut without = without_times_or_revisions(state);
            without.history_admitted_updates.clear();
            without.outbound = None;
            prop_assert_eq!(positional_decode(&encoded), without);
        }

        // Feature: update-refusals, Property 5: A run from before this change recovers its ids
        // (the codec's part: the section is stored when, and only when, it has ids)
        #[test]
        fn property_completed_updates_are_stored(
            state in arb_state(),
            completed in proptest::collection::btree_set("[a-z]{1,6}", 0..4),
        ) {
            let mut state = state;
            state.completed_updates = completed.clone();
            let encoded = encode_workflow_state(&state).expect("encodes");
            prop_assert_eq!(
                decode_workflow_state(run_key(), &encoded).expect("decodes"),
                state.clone()
            );
            let extension = &encoded[positional_encoding(&state).len()..];
            let written = !extension.is_empty()
                && decode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, extension)
                    .expect("frames")
                    .iter()
                    .any(|section| section.tag == COMPLETED_UPDATES_SECTION);
            prop_assert_eq!(written, !completed.is_empty());
            // A reader without the section sees the run holding none.
            let mut without = state.clone();
            without.completed_updates.clear();
            without.outbound = None;
            prop_assert_eq!(positional_decode(&encoded), without_times_or_revisions(without));
        }

        // Feature: activity-heartbeat-time, Property 4: Malformed extensions are
        // rejected
        #[test]
        fn property_malformed_extensions_are_rejected(
            state in arb_state(),
            malformed in arb_malformed(),
        ) {
            let bytes = with_extension(&state, &malformed_extension(&malformed));
            let error = decode_workflow_state(run_key(), &bytes)
                .expect_err("a malformed extension is refused")
                .downcast::<StateExtensionError>()
                .expect("an extension error, not a decoded state");
            prop_assert_eq!(error.kind, "workflow_hot.state_data");
            prop_assert_eq!(error.run_key, run_key());
        }

        // Feature: activity-heartbeat-time, Property 5: Unknown sections and unknown
        // activities are ignored
        #[test]
        fn property_unknown_sections_and_activities_are_ignored(
            state in arb_state(),
            // Zero is also unknown. Only the contiguous assigned tags have payload rules.
            unknown in proptest::collection::btree_map(
                prop_oneof![Just(0u32), (ACTIVITY_RETRY_EXPIRATIONS_SECTION + 1)..64],
                proptest::collection::vec(any::<u8>(), 0..16),
                0..3,
            ),
            ghosts in proptest::collection::btree_set("[A-Z]{1,8}", 0..3),
        ) {
            // Ghost ids are upper-case, so the state (lower-case ids) holds none.
            let mut entries = state
                .activities
                .iter()
                .filter_map(|(activity_id, activity)| {
                    activity.last_heartbeat_at.map(|at| (activity_id.as_str(), at))
                })
                .collect::<Vec<_>>();
            entries.extend(ghosts.iter().map(|ghost| (ghost.as_str(), at(1))));
            let mut sections = Vec::new();
            if !entries.is_empty() {
                sections.push(heartbeat_section(&entries));
            }
            let known = encode_state_extension(&state).unwrap();
            if !known.is_empty() {
                sections.extend(decode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &known).unwrap()
                    .into_iter().filter(|section| section.tag == TARGET_REVISIONS_SECTION));
            }
            sections.extend(unknown.into_iter().map(|(tag, payload)| ExtensionSection {
                tag,
                payload,
            }));
            let extension = encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &sections)
                .expect("encodes");
            let bytes = with_extension(&without_times_or_revisions(state.clone()), &extension);
            prop_assert_eq!(decode_workflow_state(run_key(), &bytes).expect("decodes"), state);
        }
    }
}
