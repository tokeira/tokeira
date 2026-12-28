//! What 0.9.1 reads of a run's state, and the sections that hold the rest.
//!
//! While a fleet is upgraded, a 0.9.1 node reads runs that this release has
//! written: when it is home to their task queue, and when it exchanges work
//! with them. The positional state and section 6 are therefore an older view
//! of the run, in 0.9.1's layout, with nothing in it that 0.9.1 doesn't have
//! and nothing that means something else to it. Sections 17 to 21 and 23 to 25
//! hold the exact values, and 0.9.1 skips them. It never writes such a run,
//! because a shard that has moved to this release never goes back, so nothing in
//! these sections can be lost.
//!
//! Payload metadata that isn't text is replaced while the view is encoded
//! (`text_metadata`), wherever it is in it. An event that waits in the buffer is
//! split as one in history is (`history_details`), except for its override.
//!
//! [`split`] decides what goes where, for the writer and for the measured
//! size. [`restore`] and [`restore_last`] put it together again, and refuse a
//! section that doesn't fit the view beside it: such a run is not one that
//! [`split`] made, and guessing which half is right could route or start work
//! twice.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

use tokeira_kernel::{
    ActivityState, BufferedEvent, ChildAtClose, ChildStartSeed, ChildWorkflowState, FieldChange,
    HistoryEventKind, VersioningOverride, WorkerDeploymentVersionRef, WorkflowState,
    WorkflowTaskFailedCause, WorkflowTaskProblem,
};
use tokeira_types::BuildId;

use super::{
    ActivityBuilds, BUFFERED_EVENT_DETAILS_SECTION, BUFFERED_OVERRIDES_SECTION, BUILDS_SECTION,
    CHILDREN_AT_CLOSE_SECTION, ExtensionSection, OWN_BUILDS_SECTION, REPORTED_CAUSE_SECTION,
    VERSIONING_OVERRIDES_SECTION, YOUNGER_CHILDREN_SECTION, decode_exact,
    history_details::{self, EventDetail},
    validate_children,
};

type Checked<T = ()> = std::result::Result<T, &'static str>;

/// The cause that 0.9.1 itself records for every number it doesn't name
/// (`wft_failed_cause_from_proto`, `crates/tokeira-edge/src/grpc/translate.rs
/// @ v0.9.1`). Part of the stored format: [`restore`] refuses a run with an
/// exact cause beside any other one.
const OLDER_CAUSE: WorkflowTaskFailedCause =
    WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure;

/// Whether this module writes and reads the section.
pub(super) fn owns(tag: u32) -> bool {
    matches!(
        tag,
        BUILDS_SECTION
            | CHILDREN_AT_CLOSE_SECTION
            | YOUNGER_CHILDREN_SECTION
            | VERSIONING_OVERRIDES_SECTION
            | REPORTED_CAUSE_SECTION
            | BUFFERED_OVERRIDES_SECTION
            | OWN_BUILDS_SECTION
            | BUFFERED_EVENT_DETAILS_SECTION
    )
}

/// Every pending child but the oldest of its workflow ID, by initiating event.
///
/// 0.9.1 keeps one child for each ID, whatever its namespace, and the last one
/// it reads wins. With the oldest it still delivers that child's result. With a
/// later one it would call the result obsolete and drop it for good
/// (`deliver_child_result`,
/// `crates/tokeira-runtime/src/publisher/outbound/close.rs @ v0.9.1`). It can't
/// start a child that it doesn't see, and says so with an error that the sender
/// retries.
pub(super) fn younger_children(state: &WorkflowState) -> Vec<&ChildWorkflowState> {
    let mut ids = BTreeSet::new();
    state
        .children
        .values()
        .filter(|child| !ids.insert(&child.child_workflow_id))
        .collect()
}

/// An override of a kind that 0.9.1 doesn't have, where `value` is one.
fn newer(value: Option<&VersioningOverride>) -> Option<&VersioningOverride> {
    value.filter(|value| match value {
        VersioningOverride::OneTime { .. } | VersioningOverride::PinnedUnrecognised { .. } => true,
        VersioningOverride::Pinned { .. } | VersioningOverride::AutoUpgrade => false,
    })
}

/// What 0.9.1 reads in place of an override that it doesn't have.
///
/// It has to route the run's next task as this release does. A one-time
/// override routes to its target. An unrecognised pin routes to the version
/// that the run is on and not to its own, so its own may never stand here. On
/// a run without a version 0.9.1 then follows the queue's configuration. If that
/// names a version, the owner refuses the start, and the task is late.
///
/// The answers are part of the stored format: [`restore`] refuses a run whose
/// override isn't the one that this function gives for the exact one.
fn substitute(
    exact: &VersioningOverride,
    run_version: Option<&WorkerDeploymentVersionRef>,
) -> Option<VersioningOverride> {
    match exact {
        VersioningOverride::Pinned { .. } | VersioningOverride::AutoUpgrade => Some(exact.clone()),
        VersioningOverride::OneTime { target: version } => Some(VersioningOverride::Pinned {
            version: version.clone(),
        }),
        VersioningOverride::PinnedUnrecognised { .. } => {
            run_version.map(|version| VersioningOverride::Pinned {
                version: version.clone(),
            })
        }
    }
}

fn run_version(state: &WorkflowState) -> Option<&WorkerDeploymentVersionRef> {
    state.versioning_info.as_ref()?.deployment_version.as_ref()
}

fn seed_override(seed: &ChildStartSeed) -> Option<&VersioningOverride> {
    newer(seed.versioning_info.as_ref()?.versioning_override.as_ref())
}

/// The only event that is held back with an override in it. The others that
/// carry one belong to a start or to a workflow task's own commands.
fn buffered_change(event: &mut BufferedEvent) -> Option<&mut FieldChange<VersioningOverride>> {
    match &mut event.kind {
        HistoryEventKind::WorkflowExecutionOptionsUpdated {
            versioning_override,
            ..
        } => Some(versioning_override),
        _ => None,
    }
}

fn buffered_override(event: &BufferedEvent) -> Option<&VersioningOverride> {
    match &event.kind {
        HistoryEventKind::WorkflowExecutionOptionsUpdated {
            versioning_override: FieldChange::Set(value),
            ..
        } => newer(Some(value)),
        _ => None,
    }
}

/// The same substitute for a change that waits in the buffer. Only the run's
/// owner reads it, so it needs no more than to be readable.
fn substitute_change(
    exact: &VersioningOverride,
    run_version: Option<&WorkerDeploymentVersionRef>,
) -> FieldChange<VersioningOverride> {
    substitute(exact, run_version).map_or(FieldChange::Clear, FieldChange::Set)
}

/// Whether the detail is one of an event that the kernel can hold back
/// (`is_externally_originated` in `tokeira-kernel/src/kernel.rs`).
///
/// The other events with details belong to a start or to a workflow task's own
/// completion, and reach history at once. In a state their kinds would have
/// fields that 0.9.1 doesn't expect, so none may stand there. A buffered event
/// has no group markers and no user metadata, section 22 has the exact metadata
/// of the whole view, and section 23 the overrides.
fn can_wait(detail: &EventDetail) -> bool {
    matches!(
        detail,
        EventDetail::ActivityStart { .. }
            | EventDetail::NexusCanceled
            | EventDetail::UpdateAdmitted(..)
            | EventDetail::UpdateCallbacks(..)
    )
}

/// The place of each buffered event that 0.9.1 can't read as it is, with the
/// event that it reads there and what that one leaves out.
///
/// The run's owner alone uses what is in the buffer, and that is never a node of
/// 0.9.1, so it needs no more than to read past the event. It gets the one that
/// it will find in history, which spares a second set of rules.
///
/// # Errors
///
/// For an event that is never held back. Writing it would make the run
/// unreadable for 0.9.1, and with it every run behind it in a queue.
fn older_events(
    state: &WorkflowState,
) -> anyhow::Result<Vec<(usize, HistoryEventKind, Vec<EventDetail>)>> {
    let mut older = Vec::new();
    for (place, event) in state.buffered_events.iter().enumerate() {
        if buffered_override(event).is_some() {
            continue;
        }
        let (kind, details) = history_details::split(&event.kind);
        if details.is_empty() {
            continue;
        }
        if !details.iter().all(can_wait) {
            // The number names the kind without its contents, which are the
            // user's.
            let bytes = postcard::to_allocvec(&event.kind)?;
            let (number, _) = postcard::take_from_bytes::<u32>(&bytes)?;
            anyhow::bail!(
                "run {} holds back an event of kind {number}, which must reach history at once",
                state.run_key.0
            );
        }
        older.push((place, kind.into_owned(), details));
    }
    Ok(older)
}

/// The activities whose build isn't the one they are routed to, with the latter,
/// on a run without a deployment.
///
/// 0.9.1 routes an activity to its build, or else to the run's
/// (`derive_activity_dispatch`,
/// `crates/tokeira-storage/src/activity_dispatch.rs @ v0.9.1`). It passes over a
/// work row that names another build than it derives itself, so what it reads
/// must lead it to the build in this release's row. An empty build, which here
/// says that the activity follows its run, would lead it to workers of a build
/// without a name. With a deployment on the run both releases do the same.
fn routed_elsewhere(state: &WorkflowState) -> Vec<(&String, &ActivityState, Option<BuildId>)> {
    if state.deployment.is_some() {
        return Vec::new();
    }
    state
        .activities
        .iter()
        .map(|(id, activity)| {
            let routed = state.activity_dispatch_queue(activity).build_id;
            (id, activity, routed)
        })
        .filter(|(_, activity, routed)| activity.build_id != *routed)
        .collect()
}

/// The older view of `state`, and the sections for what the view leaves out.
///
/// Every write of a run comes through here, so an ordinary run stays borrowed.
/// It is copied only when the view holds something else than the run. The most
/// common reason is a pending activity that follows its run's build, which the
/// Go SDK asks for by default.
pub(super) fn split(
    state: &WorkflowState,
) -> anyhow::Result<(Cow<'_, WorkflowState>, Vec<ExtensionSection>)> {
    let mut older = Cow::Borrowed(state);
    let mut sections = Vec::new();
    let mut section = |tag, payload| sections.push(ExtensionSection { tag, payload });

    let builds = ActivityBuilds::capture(state);
    if state.inherited_build_id.is_some() || !builds.is_empty() {
        section(
            BUILDS_SECTION,
            postcard::to_allocvec(&(&state.inherited_build_id, builds))?,
        );
    }
    if let Some(rows) = &state.closed_children_for_describe {
        section(CHILDREN_AT_CLOSE_SECTION, postcard::to_allocvec(rows)?);
    }

    let younger = younger_children(state);
    if !younger.is_empty() {
        section(YOUNGER_CHILDREN_SECTION, postcard::to_allocvec(&younger)?);
        let children = &mut older.to_mut().children;
        for child in younger {
            children.remove(&child.initiated_event_id);
        }
    }

    let own = newer(state.versioning_override());
    // A seed gets no substitute. 0.9.1 may own the child's shard, and would
    // start the child with it, pinned for good. Without the seed it answers
    // that none is committed, and the start waits until that shard has moved.
    let seeds: BTreeMap<_, _> = state
        .outbound
        .iter()
        .flat_map(|outbound| &outbound.child_seeds)
        .filter(|(_, seed)| seed_override(seed).is_some())
        .collect();
    if own.is_some() || !seeds.is_empty() {
        section(
            VERSIONING_OVERRIDES_SECTION,
            postcard::to_allocvec(&(own, &seeds))?,
        );
        let older = older.to_mut();
        if let Some(info) = &mut older.versioning_info
            && let Some(own) = own
        {
            info.versioning_override = substitute(own, run_version(state));
        }
        if let Some(outbound) = &mut older.outbound {
            outbound
                .child_seeds
                .retain(|event, _| !seeds.contains_key(event));
        }
    }

    if let Some(WorkflowTaskProblem::Failed(WorkflowTaskFailedCause::Reported(cause))) =
        &state.last_workflow_task_problem
    {
        section(REPORTED_CAUSE_SECTION, postcard::to_allocvec(cause)?);
        older.to_mut().last_workflow_task_problem = Some(WorkflowTaskProblem::Failed(OLDER_CAUSE));
    }

    let buffered: Vec<_> = (0_u32..)
        .zip(&state.buffered_events)
        .filter_map(|(index, event)| Some((index, buffered_override(event)?)))
        .collect();
    if !buffered.is_empty() {
        section(
            BUFFERED_OVERRIDES_SECTION,
            postcard::to_allocvec(&buffered)?,
        );
        for event in &mut older.to_mut().buffered_events {
            if let Some(exact) = buffered_override(event).cloned()
                && let Some(change) = buffered_change(event)
            {
                *change = substitute_change(&exact, run_version(state));
            }
        }
    }

    // A build without a deployment is a legacy assignment. 0.9.1 never makes
    // one and would send every activity without a build there. This release
    // sends only those that follow the run, and the view names their build.
    let assigned = state
        .build_id
        .as_ref()
        .filter(|_| state.deployment.is_none());
    let routed = routed_elsewhere(state);
    if assigned.is_some() || !routed.is_empty() {
        let own: Vec<_> = routed
            .iter()
            .map(|(id, activity, _)| (id, &activity.build_id))
            .collect();
        section(OWN_BUILDS_SECTION, postcard::to_allocvec(&(assigned, own))?);
        let older = older.to_mut();
        older.build_id = None;
        for (id, _, build) in routed {
            older
                .activities
                .get_mut(id)
                .expect("the view has the run's activities")
                .build_id = build;
        }
    }

    let events = older_events(state)?;
    if !events.is_empty() {
        let buffered = &mut older.to_mut().buffered_events;
        let mut listed = Vec::with_capacity(events.len());
        for (place, kind, details) in events {
            buffered[place].kind = kind;
            listed.push((u32::try_from(place)?, details));
        }
        section(
            BUFFERED_EVENT_DETAILS_SECTION,
            postcard::to_allocvec(&listed)?,
        );
    }
    Ok((older, sections))
}

/// What [`restore`] leaves for [`restore_last`].
#[derive(Default)]
pub(super) struct Held {
    /// The seeds of section 20, since section 6 replaces the whole outbound
    /// state.
    seeds: BTreeMap<i64, ChildStartSeed>,
    /// The builds that the view named for the activities of section 24. They
    /// follow from the restored run, which has to be complete to check them.
    routed: Vec<(String, Option<BuildId>)>,
}

/// Put back what the older view of `state` stands in for, before any other
/// section is applied: section 14 is checked against the activity builds, and
/// 12 and 13 against the versioning data.
///
/// After an error the caller must discard `state`.
pub(super) fn restore(state: &mut WorkflowState, sections: &[ExtensionSection]) -> Checked<Held> {
    if !younger_children(state).is_empty() {
        return Err("repeated child workflow ID outside its section");
    }
    let mut held = Held::default();
    // An offer in section 17 is valid only beside the activity's own build.
    if let Some(section) = sections
        .iter()
        .find(|section| section.tag == OWN_BUILDS_SECTION)
    {
        held.routed = restore_own_builds(state, &section.payload)?;
    }
    for section in sections {
        match section.tag {
            BUILDS_SECTION => restore_builds(state, &section.payload)?,
            YOUNGER_CHILDREN_SECTION => restore_children(state, &section.payload)?,
            VERSIONING_OVERRIDES_SECTION => {
                held.seeds = restore_overrides(state, &section.payload)?;
            }
            REPORTED_CAUSE_SECTION => {
                let cause = decode_exact(&section.payload).ok_or("undecodable reported cause")?;
                if state.last_workflow_task_problem
                    != Some(WorkflowTaskProblem::Failed(OLDER_CAUSE))
                {
                    return Err("reported cause without its substitute");
                }
                state.last_workflow_task_problem = Some(WorkflowTaskProblem::Failed(
                    WorkflowTaskFailedCause::Reported(cause),
                ));
            }
            BUFFERED_OVERRIDES_SECTION => restore_buffered(state, &section.payload)?,
            BUFFERED_EVENT_DETAILS_SECTION => restore_events(state, &section.payload)?,
            _ => {}
        }
    }
    Ok(held)
}

/// Finish what [`restore`] began, once every other section is applied: the
/// seeds beside those of section 6, the check of the activities' builds, and the
/// children at close, which belong to a closed run without a pending child.
pub(super) fn restore_last(
    state: &mut WorkflowState,
    Held { seeds, routed }: Held,
    sections: &[ExtensionSection],
) -> Checked {
    for (id, build) in routed {
        if state
            .activity_dispatch_queue(&state.activities[&id])
            .build_id
            != build
        {
            return Err("activity build disagrees with its substitute");
        }
    }
    if !seeds.is_empty() {
        let outbound = state.outbound.get_or_insert_default();
        for (event, seed) in seeds {
            if outbound.child_seeds.insert(event, seed).is_some() {
                return Err("child seed stored twice");
            }
        }
    }
    if let Some(section) = sections
        .iter()
        .find(|section| section.tag == CHILDREN_AT_CLOSE_SECTION)
    {
        state.closed_children_for_describe = Some(
            decode_exact::<Vec<ChildAtClose>>(&section.payload)
                .ok_or("undecodable children at close")?,
        );
    }
    validate_children(state)
}

fn restore_builds(state: &mut WorkflowState, payload: &[u8]) -> Checked {
    let (inherited, builds) = decode_exact::<(Option<BuildId>, ActivityBuilds)>(payload)
        .ok_or("undecodable build section")?;
    if inherited.is_none() && builds.is_empty() {
        return Err("empty build section");
    }
    if inherited.as_ref().is_some_and(|id| id.0.is_empty()) {
        return Err("empty inherited build in run state");
    }
    builds.apply(state)?;
    state.inherited_build_id = inherited;
    Ok(())
}

/// Returns the substitutes that it replaced.
fn restore_own_builds(
    state: &mut WorkflowState,
    payload: &[u8],
) -> Checked<Vec<(String, Option<BuildId>)>> {
    let (assigned, own) =
        decode_exact::<(Option<BuildId>, Vec<(String, Option<BuildId>)>)>(payload)
            .ok_or("undecodable own build section")?;
    if assigned.is_none() && own.is_empty() {
        return Err("empty own build section");
    }
    if state.deployment.is_some() || state.build_id.is_some() {
        return Err("own builds beside the build of the run");
    }
    if !own.windows(2).all(|pair| pair[0].0 < pair[1].0) {
        return Err("own builds out of order or listed twice");
    }
    state.build_id = assigned;
    own.into_iter()
        .map(|(id, exact)| {
            let activity = state
                .activities
                .get_mut(&id)
                .ok_or("own build without its activity")?;
            if activity.build_id == exact {
                return Err("own build that needs no section");
            }
            let routed = std::mem::replace(&mut activity.build_id, exact);
            Ok((id, routed))
        })
        .collect()
}

fn restore_children(state: &mut WorkflowState, payload: &[u8]) -> Checked {
    let younger = decode_exact::<Vec<ChildWorkflowState>>(payload)
        .ok_or("undecodable younger children section")?;
    if younger.is_empty()
        || !younger
            .windows(2)
            .all(|pair| pair[0].initiated_event_id < pair[1].initiated_event_id)
    {
        return Err("empty, unordered or duplicate younger children");
    }
    let oldest: BTreeMap<_, _> = state
        .children
        .values()
        .map(|child| (child.child_workflow_id.clone(), child.initiated_event_id))
        .collect();
    for child in younger {
        let event = child.initiated_event_id;
        if oldest
            .get(&child.child_workflow_id)
            .is_none_or(|oldest| *oldest >= event)
        {
            return Err("younger child without an older one of its workflow ID");
        }
        if state.children.insert(event, child).is_some() {
            return Err("younger child with another child's initiating event");
        }
    }
    Ok(())
}

fn restore_overrides(
    state: &mut WorkflowState,
    payload: &[u8],
) -> Checked<BTreeMap<i64, ChildStartSeed>> {
    // Read the seeds as pairs, so that a repeated key can't replace a seed
    // without a word.
    let (own, pairs) =
        decode_exact::<(Option<VersioningOverride>, Vec<(i64, ChildStartSeed)>)>(payload)
            .ok_or("undecodable versioning override section")?;
    if own.is_none() && pairs.is_empty() {
        return Err("empty versioning override section");
    }
    if let Some(own) = own {
        let info = state
            .versioning_info
            .as_mut()
            .ok_or("versioning override without versioning info")?;
        if newer(Some(&own)).is_none()
            || info.versioning_override != substitute(&own, info.deployment_version.as_ref())
        {
            return Err("versioning override disagrees with its substitute");
        }
        info.versioning_override = Some(own);
    }
    if !pairs.windows(2).all(|pair| pair[0].0 < pair[1].0) {
        return Err("child seeds out of order or listed twice");
    }
    if pairs.iter().any(|(_, seed)| seed_override(seed).is_none()) {
        return Err("child seed that needs no section");
    }
    Ok(pairs.into_iter().collect())
}

fn restore_buffered(state: &mut WorkflowState, payload: &[u8]) -> Checked {
    let overrides = decode_exact::<Vec<(u32, VersioningOverride)>>(payload)
        .ok_or("undecodable buffered override section")?;
    if overrides.is_empty() || !overrides.windows(2).all(|pair| pair[0].0 < pair[1].0) {
        return Err("empty, unordered or duplicate buffered overrides");
    }
    let run_version = run_version(state).cloned();
    for (index, exact) in overrides {
        let change = usize::try_from(index)
            .ok()
            .and_then(|index| state.buffered_events.get_mut(index))
            .and_then(buffered_change)
            .ok_or("buffered override without its event")?;
        if newer(Some(&exact)).is_none()
            || *change != substitute_change(&exact, run_version.as_ref())
        {
            return Err("buffered override disagrees with its substitute");
        }
        *change = FieldChange::Set(exact);
    }
    Ok(())
}

fn restore_events(state: &mut WorkflowState, payload: &[u8]) -> Checked {
    let events = decode_exact::<Vec<(u32, Vec<EventDetail>)>>(payload)
        .ok_or("undecodable buffered event section")?;
    if events.is_empty() || !events.windows(2).all(|pair| pair[0].0 < pair[1].0) {
        return Err("empty, unordered or duplicate buffered events");
    }
    for (place, details) in events {
        let event = usize::try_from(place)
            .ok()
            .and_then(|place| state.buffered_events.get_mut(place))
            .ok_or("buffered event out of range")?;
        history_details::check_list(&details)?;
        for detail in details {
            if !can_wait(&detail) {
                return Err("detail of an event that is never held back");
            }
            history_details::restore_kind(&mut event.kind, detail)?;
        }
    }
    Ok(())
}
