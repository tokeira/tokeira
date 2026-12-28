//! Values of both releases that their encoders accept.

use tokeira_kernel as now;
use tokeira_types::{BuildId, DeploymentId, ExecutionStatus, RunKey, WorkflowId};
use uuid::Uuid;

use super::shape::{drawn, drawn_variant, full, variants};
use crate::{codec, previous_release as then};

pub(crate) fn run_key() -> RunKey {
    RunKey(Uuid::from_u128(7))
}

/// A value with nothing in it.
pub(crate) fn plain<T: serde::de::DeserializeOwned>() -> T {
    drawn(&[])
}

/// A small choice from the front of `bytes`, and 0 after the last one.
fn pick(bytes: &mut &[u8], below: u8) -> u8 {
    let Some((first, rest)) = bytes.split_first() else {
        return 0;
    };
    *bytes = rest;
    first % below
}

macro_rules! buffered_event {
    ($name:ident, $types:ident $(, $added:ident)*) => {
        /// The events that a start, a workflow task or one of its commands
        /// writes are never held back (`is_externally_originated` in the
        /// kernel). 1.32 widened some of these kinds and has new ones.
        pub(super) fn $name(event: &$types::BufferedEvent) -> bool {
            use $types::HistoryEventKind as Kind;
            !matches!(
                event.kind,
                Kind::WorkflowExecutionStarted { .. }
                    | Kind::WorkflowExecutionStartedV2 { .. }
                    | Kind::WorkflowExecutionContinuedAsNew { .. }
                    | Kind::WorkflowTaskStarted { .. }
                    | Kind::WorkflowTaskFailed { .. }
                    | Kind::ActivityTaskScheduled { .. }
                    | Kind::StartChildWorkflowExecutionInitiatedV2 { .. }
                    $(| Kind::$added { .. })*
            )
        }
    };
}

buffered_event!(buffered_then, then);
buffered_event!(
    buffered_now,
    now,
    WorkflowExecutionStartedV3,
    WorkflowExecutionUpdateAcceptedV2,
    WorkflowExecutionUpdateCompletedV2,
    WorkflowExecutionUpdateCompletedV3,
    SignalExternalWorkflowExecutionInitiatedChildOnly,
    RequestCancelExternalWorkflowExecutionInitiatedChildOnly,
    RequestCancelExternalWorkflowExecutionInitiatedWithReason
);

/// Make a state one that 0.9.1 writes. The bytes choose which of its sections
/// there are, and 0xff chooses every one.
fn settle_then(
    state: &mut then::WorkflowState,
    children: Vec<then::ChildWorkflowState>,
    bytes: &mut &[u8],
) {
    state.run_key = run_key();
    state.children = children
        .into_iter()
        .zip(1_i64..)
        .map(|(mut child, event)| {
            child.initiated_event_id = event;
            (child.child_workflow_id.clone(), child)
        })
        .collect();
    state.buffered_events.retain(buffered_then);
    state.signal_count = u64::from(pick(bytes, 3));
    if pick(bytes, 2) == 1 {
        state.used_worker_deployment_versions = Some(vec!["a.1".into()]);
    }
    if pick(bytes, 2) == 1 {
        state.history_admitted_updates = state.admitted_updates.iter().cloned().collect();
        state.completed_updates = ["done".to_owned()].into();
    }
    if let Some(task) = &mut state.pending_workflow_task
        && pick(bytes, 2) == 1
    {
        task.original_scheduled_at = Some(task.scheduled_at);
    }
    let outbound = state.outbound.get_or_insert_default();
    outbound.version = then::OUTBOUND_STATE_VERSION;
    for (id, activity) in &mut state.activities {
        activity.activity_id.clone_from(id);
        if pick(bytes, 2) == 1 {
            activity.last_heartbeat_at = Some(activity.scheduled_at);
        }
        if let (Some(worker_identity), Some(_), Some(_), attempt @ 1.., event @ 1.., false) = (
            activity.started_identity.clone(),
            activity.started_at,
            activity.started_event_id,
            activity.attempt,
            activity.schedule_event_id,
            id.is_empty(),
        ) && pick(bytes, 2) == 1
        {
            state.activity_start_receipts.insert(
                id.clone(),
                then::ActivityStartReceipt {
                    request_id: Uuid::from_u128(5),
                    schedule_event_id: event,
                    attempt,
                    offered_stamp: 1,
                    worker_identity,
                    selected_queue: tokeira_types::QueueKey {
                        namespace_id: state.namespace_id,
                        task_queue: activity.task_queue.clone(),
                        task_kind: tokeira_types::TaskKind::Activity,
                        deployment: activity.deployment.clone(),
                        build_id: activity.build_id.clone(),
                    },
                    dispatch_revision: 3,
                },
            );
        }
    }
    state
        .activity_start_receipts
        .retain(|_, receipt| i32::try_from(receipt.attempt).is_ok());
}

/// A state that 0.9.1 can write.
pub(crate) fn state_then(shape: &[u8], mut sections: &[u8]) -> then::WorkflowState {
    let mut state: then::WorkflowState = drawn(shape);
    // What the state takes from a small draw is mostly its first fields, so
    // the parts that rows come from get bytes of their own.
    let tail = &shape[shape.len() / 2..];
    state.outbound = Some(drawn(tail));
    settle_then(&mut state, drawn(tail), &mut sections);
    state
}

/// A state as 0.9.1 leaves it in a run that has work, for the rows that it
/// derives. The draw decides which work there is and how far it has come.
pub(crate) fn state_with_work_then(shape: &[u8], work: &[u8]) -> then::WorkflowState {
    let mut state = state_then(shape, work);
    let bytes = &mut &work[..];
    let tail = &shape[shape.len() / 3..];
    if pick(bytes, 3) != 0 {
        state.pending_workflow_task = Some(drawn(tail));
    }
    let activities: Vec<then::ActivityState> = drawn(&tail[tail.len() / 3..]);
    for (mut activity, id) in activities.into_iter().zip(["a", "b", "c"]) {
        activity.activity_id = id.into();
        state.activities.insert(id.into(), activity);
    }
    // A start sets both or neither. An activity copies its run's, or has none
    // from an earlier release; one of its own covers more.
    let mut versions = || match pick(bytes, 3) {
        0 => (None, None),
        1 => (Some(DeploymentId("d".into())), Some(BuildId("1".into()))),
        _ => (Some(DeploymentId("d".into())), Some(BuildId("2".into()))),
    };
    (state.deployment, state.build_id) = versions();
    for activity in state.activities.values_mut() {
        (activity.deployment, activity.build_id) = versions();
    }
    if pick(bytes, 4) != 0 {
        state.status = then::ExecutionStatus::Running;
    }
    if let Some(task) = &mut state.pending_workflow_task {
        task.logical_seq.0 = 1 + task.logical_seq.0 % 8;
        if pick(bytes, 4) != 0 {
            task.started_event_id = None;
            task.task_type = then::WorkflowTaskType::Normal;
        }
    }
    state.activities.remove("");
    let mut event = 0;
    for activity in state.activities.values_mut() {
        event += 1;
        activity.schedule_event_id = event;
        activity.attempt = 1 + activity.attempt % 8;
        activity.stamp %= 8;
        // 0.9.1 sets the two marks together, and an attempt that waits has
        // its own schedule time.
        if activity.started_at.is_none() || pick(bytes, 4) != 0 {
            activity.started_at = None;
            activity.started_event_id = None;
        } else {
            activity.started_event_id = Some(event + 100);
        }
        activity
            .current_attempt_scheduled_at
            .get_or_insert(activity.scheduled_at);
    }
    // A receipt belongs to one start, which the lines above may have moved.
    state.activity_start_receipts.clear();
    // Each kind of operation is kept by the event that began it.
    state.pending_external_signals = (1..)
        .zip(std::mem::take(&mut state.pending_external_signals).into_values())
        .map(|(event, mut signal)| {
            signal.initiated_event_id = event;
            (event, signal)
        })
        .collect();
    state.pending_external_cancels = (1..)
        .zip(std::mem::take(&mut state.pending_external_cancels).into_values())
        .map(|(event, mut cancel)| {
            cancel.initiated_event_id = event;
            (event, cancel)
        })
        .collect();
    for (operation, event) in state.pending_nexus_operations.values_mut().zip(1..) {
        operation.scheduled_event_id = event;
    }
    let outbound = state.outbound.get_or_insert_default();
    outbound.child_releases = (1..)
        .zip(std::mem::take(&mut outbound.child_releases).into_values())
        .map(|(event, mut release)| {
            release.initiating_event = event;
            (event, release)
        })
        .collect();
    state
}

/// A state with every optional field and every section of 0.9.1.
pub(super) fn full_state_then(round: u8) -> then::WorkflowState {
    let mut state: then::WorkflowState = full(round);
    state.outbound = Some(full(round));
    settle_then(&mut state, full(round), &mut [0xff; 64].as_slice());
    // This one is a hash set, which has no order to compare bytes by.
    let first = state.admitted_updates.iter().next().cloned();
    state.admitted_updates = first.into_iter().collect();
    state.history_admitted_updates = state.admitted_updates.iter().cloned().collect();
    state
}

/// What 1.32 reads from a state that 0.9.1 wrote.
pub(crate) fn upgraded(state: &then::WorkflowState) -> now::WorkflowState {
    let bytes = then::encode_workflow_state(state).expect("0.9.1 writes it");
    codec::decode_workflow_state(state.run_key, &bytes).expect("1.32 reads what 0.9.1 wrote")
}

/// One event of each kind that can be held back and that 0.9.1 doesn't have.
pub(super) fn new_buffered_events(bytes: &[u8]) -> Vec<now::BufferedEvent> {
    use now::HistoryEventKind as Kind;
    let events: Vec<_> = (0..variants::<Kind>())
        .map(|index| drawn_variant(index, bytes))
        .filter(|kind| {
            matches!(
                kind,
                Kind::ActivityTaskStartedWithVersion { .. }
                    | Kind::NexusOperationCanceledWithFailure { .. }
                    | Kind::WorkflowUpdateCallbacksAttached { .. }
                    | Kind::WorkflowExecutionUpdateAdmittedV2 { .. }
            )
        })
        .map(|kind| now::BufferedEvent {
            admitted_at: time::OffsetDateTime::UNIX_EPOCH,
            kind,
            principal: None,
        })
        .collect();
    assert_eq!(events.len(), 4);
    events
}

/// A state of the current type as its fields allow. It often holds an event of
/// a kind that 0.9.1 doesn't have.
pub(super) fn state_now(shape: &[u8]) -> now::WorkflowState {
    let mut state: now::WorkflowState = drawn(shape);
    state.run_key = run_key();
    state.buffered_events.retain(buffered_now);
    let mut outbound: now::OutboundState = drawn(&shape[shape.len() / 2..]);
    outbound.version = now::OUTBOUND_STATE_VERSION;
    state.outbound = Some(outbound);
    state
}

/// Add what no value holds by itself, because it is stored outside the
/// positional state or because it needs something else beside it. Each form
/// gets a place in one case of four, where the state has room for it.
pub(super) fn add_forms(state: &mut now::WorkflowState, mut bytes: &[u8]) {
    let new_events = new_buffered_events(&bytes[bytes.len() / 2..]);
    let mut one_in_four = || pick(&mut bytes, 4) == 1;
    state
        .buffered_events
        .extend(new_events.into_iter().filter(|_| one_in_four()));
    if one_in_four() {
        state.inherited_build_id = Some(BuildId("inherited".into()));
    }
    // A build without a deployment, on the run or on the activity alone.
    if one_in_four() {
        state.deployment = None;
        state.build_id = Some(BuildId("legacy".into()));
    }
    for activity in state.activities.values_mut() {
        if one_in_four() {
            activity.deployment = None;
            activity.build_id = None;
        }
        if one_in_four() {
            activity.deployment = None;
            activity.build_id = Some(BuildId(String::new()));
        }
    }
    for activity in state.activities.values_mut() {
        if one_in_four() {
            activity.pause_request_id = "pause".into();
        }
        if one_in_four() {
            activity.kept_retry_expiration = Some(None);
        }
        if one_in_four() {
            activity.kept_retry_expiration = Some(Some(activity.scheduled_at));
        }
        if one_in_four() {
            activity.worker_versioning.deployment_seen = true;
            activity.worker_versioning.last_deployment = Some(version("activity"));
        }
        if one_in_four() {
            activity.worker_versioning.assignment = Some(now::ActivityBuildAssignment::Workflow);
        } else if one_in_four()
            && activity.started_at.is_none()
            && activity.started_event_id.is_none()
        {
            activity.build_id = Some(BuildId(String::new()));
            activity.worker_versioning.offered_build = Some(now::OfferedBuild::Unversioned);
        }
    }
    // A real schedule has a distinct positive event. With an arbitrary
    // zero, only the reader that sees a stopped delivery as pending would
    // reject its identity, hiding the row this example is meant to test.
    for (event, operation) in (1..).zip(state.pending_nexus_operations.values_mut()) {
        operation.scheduled_event_id = event;
        operation.delivery_stopped = one_in_four();
        if one_in_four() {
            operation.last_attempt_complete_time = Some(operation.scheduled_at);
        }
    }
    let admitted: Vec<_> = state.admitted_updates.iter().cloned().collect();
    for update in admitted {
        if one_in_four() {
            state
                .held_update_callbacks
                .insert(update.clone(), vec![held(&update)]);
        }
    }
    if let Some(info) = &mut state.versioning_info {
        if one_in_four() {
            info.version_transition = Some(now::VersionTarget::Unversioned);
        }
        if one_in_four() {
            info.last_notified_target_version = Some(now::VersionTarget::Unversioned);
            info.last_notified_revision = 4;
        }
        if one_in_four() {
            info.declined_target_version_upgrade = Some(now::VersionTarget::Unversioned);
            info.declined_revision = 5;
        }
    }
    let mut started = false;
    if let Some(task) = &mut state.pending_workflow_task {
        started = task.started_event_id.is_some();
        // Without a start this is an operand that no release stores.
        if one_in_four() {
            task.target_revision_number = -1;
        }
    }
    if one_in_four() {
        state.workflow_task_build = Some(BuildId("task".into()));
    }
    if started && one_in_four() {
        state.workflow_task_redirect_counter = 2;
    }
    if one_in_four()
        && let Some(mut child) = state.children.values().next().cloned()
    {
        child.initiated_event_id = 1 + state.children.keys().max().copied().unwrap_or_default();
        state.children.insert(child.initiated_event_id, child);
    }
    if one_in_four() && !state.is_open() {
        state.children.clear();
        state.closed_children_for_describe = Some(vec![child_at_close()]);
    }
    if one_in_four() {
        state.last_workflow_task_problem = Some(now::WorkflowTaskProblem::Failed(
            now::WorkflowTaskFailedCause::Reported(99),
        ));
    }
    for override_ in [one_time(), unrecognised()] {
        if one_in_four() {
            let info = state.versioning_info.get_or_insert_default();
            info.versioning_override = Some(override_.clone());
        }
        if one_in_four() {
            let seed = child_seed(override_.clone());
            let outbound = state.outbound.get_or_insert_default();
            outbound.child_seeds.insert(7, seed);
        }
        if one_in_four() {
            state.buffered_events.push(options_update(override_));
        }
    }
    if one_in_four() {
        let info = state.versioning_info.get_or_insert_default();
        info.deployment_version = Some(version("run"));
    }
}

/// The same run with other metadata: each value that holds a replacement
/// character gets bytes in its place that aren't text. No other text that the
/// states of [`state_then`] hold has one, but a large number can have the same
/// three bytes. It becomes another number, and the rest stays as it is.
pub(super) fn with_binary_metadata(state: &now::WorkflowState) -> now::WorkflowState {
    // As long as the character, so that every length stays right, and with the
    // high bit in each byte, because a number would end at one without it. The
    // second is text up to its last byte, and the third a character that breaks
    // off before another one does.
    let binary = [b"\xff\xfe\xfd", b"\xc3\xa9\xff", b"\xe2\x82\xc3"];
    let mut bytes = codec::encode_workflow_state(state).expect("a state of 1.32");
    let mut from = 0;
    for value in binary.iter().cycle() {
        let mut places = bytes[from..].windows(3);
        let Some(at) = places.position(|at| at == b"\xef\xbf\xbd") else {
            break;
        };
        from += at + 3;
        bytes[from - 3..from].copy_from_slice(*value);
    }
    codec::decode_workflow_state(run_key(), &bytes).expect("the same state with other metadata")
}

pub(super) fn one_time() -> now::VersioningOverride {
    now::VersioningOverride::OneTime {
        target: version("one-time"),
    }
}

pub(super) fn unrecognised() -> now::VersioningOverride {
    now::VersioningOverride::PinnedUnrecognised {
        version: version("pinned"),
        behavior: 7,
    }
}

/// The start that a child waits for, with this override.
pub(super) fn child_seed(override_: now::VersioningOverride) -> now::ChildStartSeed {
    now::ChildStartSeed {
        versioning_info: Some(now::WorkflowVersioningInfo {
            versioning_override: Some(override_),
            ..Default::default()
        }),
        ..plain()
    }
}

/// An options event with this override, held back until a workflow task ends.
pub(super) fn options_update(override_: now::VersioningOverride) -> now::BufferedEvent {
    now::BufferedEvent {
        admitted_at: time::OffsetDateTime::UNIX_EPOCH,
        kind: now::HistoryEventKind::WorkflowExecutionOptionsUpdated {
            identity: String::new(),
            versioning_override: now::FieldChange::Set(override_),
            completion_callbacks: now::FieldChange::Unchanged,
            attached_completion_callbacks: Vec::new(),
            attached_links: Vec::new(),
            attached_request_id: None,
            priority: now::FieldChange::Unchanged,
        },
        principal: None,
    }
}

pub(super) fn version(build: &str) -> now::WorkerDeploymentVersionRef {
    now::WorkerDeploymentVersionRef {
        deployment_name: "deployment".into(),
        build_id: build.into(),
    }
}

pub(super) fn held(update: &str) -> now::WorkflowUpdateOptionsUpdate {
    now::WorkflowUpdateOptionsUpdate {
        update_id: update.into(),
        attached_request_id: "request".into(),
        attached_completion_callbacks: vec![vec![0xff]],
    }
}

pub(super) fn child_at_close() -> now::ChildAtClose {
    now::ChildAtClose {
        workflow_id: WorkflowId("child".into()),
        run_id: None,
        workflow_type: tokeira_types::WorkflowType("type".into()),
        initiated_event_id: 5,
        parent_close_policy: now::ParentClosePolicy::Abandon,
    }
}

/// A payload whose metadata 0.9.1 can't read as text.
pub(super) fn binary_payload() -> tokeira_types::Payload {
    tokeira_types::Payload {
        data: b"1".to_vec(),
        metadata: [("encoding".to_owned(), vec![0xff, 0xfe])].into(),
        external_payloads: Vec::new(),
    }
}

/// An open run with a started workflow task and nothing else.
pub(super) fn plain_state() -> now::WorkflowState {
    let mut state = upgraded(&state_then(&[], &[]));
    assert_eq!(state.status, ExecutionStatus::Running);
    state.workflow_id = WorkflowId("workflow".into());
    state
}
