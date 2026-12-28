//! The hot-state and history codecs, from `tokeira-storage/src/codec.rs` and
//! `codec/activity_receipts.rs` at the tag.
//!
//! [`decode`] ignores what follows a value, as `postcard::from_bytes` does.
//! Only the state extension and its sections must be used up.

use std::collections::BTreeSet;

use anyhow::Result;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use time::OffsetDateTime;
use tokeira_types::RunKey;

use super::{HistoryEvent, OUTBOUND_STATE_VERSION, OutboundState, WorkflowState};
use crate::codec::{BlobFormatError, StateExtensionError};
use activity_receipts::validate_activity_receipts;

pub const WORKFLOW_STATE_ENVELOPE_VERSION: u32 = 0x544B_5734;
pub const PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION: u32 = 0x544B_5733;
pub const PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION: u32 = 0x544B_5753;
pub const PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION: u32 = 0x544B_5732;
pub const HISTORY_BATCH_ENVELOPE_VERSION: u32 = 0x544B_4832;
pub const PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION: u32 = 0x544B_4842;
pub const WORKFLOW_STATE_EXTENSION_MAGIC: u32 = 0x544B_5758;
pub const ACTIVITY_HEARTBEAT_SECTION: u32 = 1;
pub const SIGNAL_COUNT_SECTION: u32 = 2;
pub const USED_WORKER_DEPLOYMENT_VERSIONS_SECTION: u32 = 3;
pub const HISTORY_ADMITTED_UPDATES_SECTION: u32 = 4;
pub const COMPLETED_UPDATES_SECTION: u32 = 5;
pub const OUTBOUND_STATE_SECTION: u32 = 6;
pub const ACTIVITY_START_RECEIPTS_SECTION: u32 = 7;
pub const WORKFLOW_TASK_ORIGINAL_SCHEDULE_SECTION: u32 = 8;
const WORKFLOW_STATE_KIND: &str = "workflow_hot.state_data";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionSection {
    pub tag: u32,
    pub payload: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct ActivityHeartbeat {
    activity_id: String,
    last_heartbeat_at: OffsetDateTime,
}

pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    postcard::to_allocvec(value).map_err(Into::into)
}

pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    postcard::from_bytes(bytes).map_err(Into::into)
}

pub fn encode_workflow_state(state: &WorkflowState) -> Result<Vec<u8>> {
    validate_outbound_state(state)?;
    validate_activity_receipts(state).map_err(|defect| StateExtensionError {
        kind: WORKFLOW_STATE_KIND,
        run_key: state.run_key,
        defect,
    })?;
    let mut bytes = encode_enveloped(WORKFLOW_STATE_ENVELOPE_VERSION, state)?;
    bytes.extend(encode_state_extension(state)?);
    Ok(bytes)
}

pub fn decode_workflow_state(run_key: RunKey, bytes: &[u8]) -> Result<WorkflowState> {
    let payload = envelope_payload(
        WORKFLOW_STATE_KIND,
        &[
            WORKFLOW_STATE_ENVELOPE_VERSION,
            PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION,
            PREVIOUS_WORKFLOW_STATE_ENVELOPE_VERSION,
            PRE_OUTBOUND_WORKFLOW_STATE_ENVELOPE_VERSION,
        ],
        run_key,
        bytes,
    )?;
    let (mut state, extension) = postcard::take_from_bytes::<WorkflowState>(payload)?;
    if !extension.is_empty() {
        apply_state_extension(&mut state, extension).map_err(|defect| StateExtensionError {
            kind: WORKFLOW_STATE_KIND,
            run_key,
            defect,
        })?;
    }
    let (version, _) = postcard::take_from_bytes::<u32>(bytes)?;
    if matches!(
        version,
        WORKFLOW_STATE_ENVELOPE_VERSION | PRE_ACTIVITY_RECEIPT_WORKFLOW_STATE_ENVELOPE_VERSION
    ) {
        state.outbound.get_or_insert_with(Default::default);
        validate_outbound_state(&state)?;
    }
    if version != WORKFLOW_STATE_ENVELOPE_VERSION && !state.activity_start_receipts.is_empty() {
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
        Some(outbound) if outbound.version != OUTBOUND_STATE_VERSION => {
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

pub fn encode_state_extension(state: &WorkflowState) -> postcard::Result<Vec<u8>> {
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
    encode_extension(WORKFLOW_STATE_EXTENSION_MAGIC, &sections)
}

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
            COMPLETED_UPDATES_SECTION => {
                let update_ids = decode_exact::<Vec<String>>(&section.payload)
                    .ok_or("undecodable completed updates section")?;
                if !update_ids.windows(2).all(|pair| pair[0] < pair[1]) {
                    return Err("completed updates out of order or listed twice");
                }
                state.completed_updates = update_ids.into_iter().collect();
            }
            OUTBOUND_STATE_SECTION => {
                let outbound = decode_exact::<OutboundState>(&section.payload)
                    .ok_or("undecodable required outbound state section")?;
                if outbound.version != OUTBOUND_STATE_VERSION {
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
            _ => {}
        }
    }
    Ok(())
}

fn apply_history_admitted_updates_section(
    state: &mut WorkflowState,
    payload: &[u8],
) -> std::result::Result<(), &'static str> {
    let update_ids = decode_exact::<Vec<String>>(payload)
        .ok_or("undecodable history-admitted updates section")?;
    if !update_ids.windows(2).all(|pair| pair[0] < pair[1]) {
        return Err("history-admitted updates out of order or listed twice");
    }
    state.history_admitted_updates = update_ids
        .into_iter()
        .filter(|update_id| state.admitted_updates.contains(update_id))
        .collect();
    Ok(())
}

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
        if let Some(activity) = state.activities.get_mut(&heartbeat.activity_id) {
            activity.last_heartbeat_at = Some(heartbeat.last_heartbeat_at);
        }
    }
    Ok(())
}

pub fn encode_extension(magic: u32, sections: &[ExtensionSection]) -> postcard::Result<Vec<u8>> {
    if sections.is_empty() {
        return Ok(Vec::new());
    }
    postcard::to_allocvec(&(magic, sections))
}

pub fn decode_extension(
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

pub fn decode_exact<T: DeserializeOwned>(bytes: &[u8]) -> Option<T> {
    match postcard::take_from_bytes::<T>(bytes) {
        Ok((value, [])) => Some(value),
        _ => None,
    }
}

pub fn encode_history_events(events: &[HistoryEvent]) -> Result<Vec<u8>> {
    encode_enveloped(HISTORY_BATCH_ENVELOPE_VERSION, &events)
}

pub fn decode_history_events(run_key: RunKey, bytes: &[u8]) -> Result<Vec<HistoryEvent>> {
    decode(envelope_payload(
        "history_batch.events_data",
        &[
            HISTORY_BATCH_ENVELOPE_VERSION,
            PREVIOUS_HISTORY_BATCH_ENVELOPE_VERSION,
        ],
        run_key,
        bytes,
    )?)
}

fn encode_enveloped<T: Serialize>(version: u32, payload: &T) -> Result<Vec<u8>> {
    encode(&(version, payload))
}

fn envelope_payload<'a>(
    kind: &'static str,
    accepted: &[u32],
    run_key: RunKey,
    bytes: &'a [u8],
) -> Result<&'a [u8]> {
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

mod activity_receipts {
    use serde::{Deserialize, Serialize};
    use tokeira_types::{
        BuildId, DeploymentId, NamespaceId, QueueKey, TaskKind, TaskQueueName, WorkerIdentity,
    };
    use uuid::Uuid;

    use super::{
        super::{ActivityStartReceipt, WorkflowState},
        decode_exact,
    };

    #[derive(Debug, Serialize, Deserialize)]
    struct FrozenReceipt {
        activity_id: String,
        request_id: [u8; 16],
        schedule_event_id: i64,
        attempt: u32,
        offered_stamp: u64,
        worker_identity: String,
        namespace_id: [u8; 16],
        task_queue: String,
        deployment: Option<String>,
        build_id: Option<String>,
        dispatch_revision: i64,
    }

    pub(super) fn encode(state: &WorkflowState) -> postcard::Result<Vec<u8>> {
        let entries = state
            .activity_start_receipts
            .iter()
            .map(|(id, receipt)| FrozenReceipt {
                activity_id: id.clone(),
                request_id: *receipt.request_id.as_bytes(),
                schedule_event_id: receipt.schedule_event_id,
                attempt: receipt.attempt,
                offered_stamp: receipt.offered_stamp,
                worker_identity: receipt.worker_identity.0.clone(),
                namespace_id: *receipt.selected_queue.namespace_id.0.as_bytes(),
                task_queue: receipt.selected_queue.task_queue.0.clone(),
                deployment: receipt
                    .selected_queue
                    .deployment
                    .as_ref()
                    .map(|value| value.0.clone()),
                build_id: receipt
                    .selected_queue
                    .build_id
                    .as_ref()
                    .map(|value| value.0.clone()),
                dispatch_revision: receipt.dispatch_revision,
            })
            .collect::<Vec<_>>();
        postcard::to_allocvec(&entries)
    }

    pub(super) fn apply(state: &mut WorkflowState, payload: &[u8]) -> Result<(), &'static str> {
        let entries = decode_exact::<Vec<FrozenReceipt>>(payload)
            .ok_or("undecodable activity-start receipt section")?;
        if !entries
            .windows(2)
            .all(|pair| pair[0].activity_id < pair[1].activity_id)
        {
            return Err("activity-start receipts out of order or listed twice");
        }
        state.activity_start_receipts = entries
            .into_iter()
            .map(|entry| {
                (
                    entry.activity_id,
                    ActivityStartReceipt {
                        request_id: Uuid::from_bytes(entry.request_id),
                        schedule_event_id: entry.schedule_event_id,
                        attempt: entry.attempt,
                        offered_stamp: entry.offered_stamp,
                        worker_identity: WorkerIdentity(entry.worker_identity),
                        selected_queue: QueueKey {
                            namespace_id: NamespaceId(Uuid::from_bytes(entry.namespace_id)),
                            task_queue: TaskQueueName(entry.task_queue),
                            task_kind: TaskKind::Activity,
                            deployment: entry.deployment.map(DeploymentId),
                            build_id: entry.build_id.map(BuildId),
                        },
                        dispatch_revision: entry.dispatch_revision,
                    },
                )
            })
            .collect();
        validate_activity_receipts(state)
    }

    pub(crate) fn validate_activity_receipts(state: &WorkflowState) -> Result<(), &'static str> {
        for (id, receipt) in &state.activity_start_receipts {
            if id.is_empty()
                || receipt.request_id.is_nil()
                || receipt.schedule_event_id <= 0
                || receipt.attempt == 0
                || i32::try_from(receipt.attempt).is_err()
                || i64::try_from(receipt.offered_stamp).is_err()
                || receipt.dispatch_revision < 0
            {
                return Err("invalid activity-start receipt identity");
            }
            let activity = state
                .activities
                .get(id)
                .ok_or("activity-start receipt has no activity")?;
            if activity.activity_id != *id
                || activity.schedule_event_id != receipt.schedule_event_id
                || activity.attempt != receipt.attempt
                || activity.started_at.is_none()
                || activity.started_event_id.is_none()
                || activity.started_identity.as_ref() != Some(&receipt.worker_identity)
            {
                return Err("activity-start receipt does not match its started incarnation");
            }
            if receipt.selected_queue.namespace_id != state.namespace_id
                || receipt.selected_queue.task_kind != TaskKind::Activity
            {
                return Err("activity-start receipt does not match its namespace and task kind");
            }
        }
        Ok(())
    }
}
