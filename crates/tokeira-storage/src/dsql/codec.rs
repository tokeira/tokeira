//! Binary persistence codecs for DSQL `BYTEA` columns.
//!
//! The DSQL schema deliberately keeps many domain objects as opaque blobs
//! instead of decomposing every kernel field into relational columns. The
//! authoritative transition log remains history-first; side tables expose only
//! the indexed fields needed for routing, sweeping, and dispatch. Postcard is
//! used here because these blobs are internal to Tokeira storage, not part of
//! the public Temporal wire contract.

use std::{collections::BTreeMap, sync::Mutex};

use anyhow::{Result, bail, ensure};
use serde::{Serialize, de::DeserializeOwned};
use tokeira_kernel::state::Priority;
use tokeira_types::{Payloads, WorkflowRuleRecord};

// The hot-state and history-batch envelopes, and the encodings of the rows the
// paged bulk writes size, live in the feature-independent `crate::codec`: the
// in-memory store accounts the History Size and DSQL's transaction limits with
// the same bytes. They are re-exported here so DSQL call sites keep one codec
// path.
pub use crate::codec::{
    BlobFormatError, StateExtensionError, UnknownStoredForm, decode_backlog_payload,
    decode_history_events, decode_history_principals, decode_memo, decode_projection_context,
    decode_timer_state, decode_workflow_state, encode_backlog_payload, encode_history_events,
    encode_history_principals, encode_memo, encode_projection_context, encode_timer_state,
    encode_workflow_state, ensure_contiguous_prefix, history_batch_encoded_len, is_undecodable,
    measured_state_len, reset_history_batches,
};
use crate::{
    StoredNamespace, StoredTaskQueueConfig, StoredTaskQueueConfigKind,
    StoredTaskQueueConfigMetadata, StoredWorkerDeployment, WorkerComputeControllerRecord,
};

const TASK_QUEUE_CONFIG_DOCUMENT_VERSION: u32 = 1;

/// Postcard's encoded empty sequence retained for the locked `projection_log.ops_data` column.
///
/// Snapshot projection records no longer carry delta operations, but V010 keeps
/// this column `NOT NULL`. Writing the established one-byte representation keeps
/// new rows compatible without retaining the retired kernel type or its codec.
pub const LEGACY_EMPTY_PROJECTION_OPS_DATA: &[u8] = &[0];

#[derive(Serialize, serde::Deserialize)]
struct TaskQueueConfigDocument {
    version: u32,
    namespace_id: tokeira_types::NamespaceId,
    task_queue: tokeira_types::TaskQueueName,
    kind: i16,
    revision: u64,
    queue_rate_limit: Option<f32>,
    queue_rate_limit_metadata: Option<StoredTaskQueueConfigMetadata>,
    fairness_key_rate_limit_default: Option<f32>,
    fairness_key_rate_limit_metadata: Option<StoredTaskQueueConfigMetadata>,
    fairness_weight_overrides: BTreeMap<String, f32>,
}

/// Encode a persisted value with postcard.
///
/// Keep this generic helper small and boring: schema compatibility is enforced
/// by the typed wrappers below, so call sites should name the domain payload
/// they are storing instead of invoking postcard directly.
pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    postcard::to_allocvec(value).map_err(Into::into)
}

/// Decode a persisted value with postcard.
///
/// Decode errors are intentionally surfaced as storage errors. A corrupt blob
/// means the repository cannot safely infer derived state from that row.
pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    postcard::from_bytes(bytes).map_err(Into::into)
}

/// Keep the original positional prefix intact for readers that ignore trailing bytes.
pub fn encode_worker_compute_controller(record: &WorkerComputeControllerRecord) -> Result<Vec<u8>> {
    let mut bytes = encode(record)?;
    match record.format_version {
        1 => ensure!(
            record.provider_check.is_none(),
            "controller format version 1 cannot store a provider check"
        ),
        2 => bytes.extend(encode(&record.provider_check)?),
        version => bail!("unsupported worker compute controller format version {version}"),
    }
    Ok(bytes)
}

/// A missing suffix is valid after an older binary rewrites a version 2 record.
/// A partial or extended suffix cannot safely be interpreted as an absent check.
pub fn decode_worker_compute_controller(bytes: &[u8]) -> Result<WorkerComputeControllerRecord> {
    let (version, _) = postcard::take_from_bytes::<u16>(bytes)?;
    if !matches!(version, 1 | 2) {
        return Err(crate::codec::unsupported_version(
            "worker compute controller format",
            u32::from(version),
            2,
        ));
    }
    let (mut record, suffix) = postcard::take_from_bytes::<WorkerComputeControllerRecord>(bytes)?;
    if version == 2 && !suffix.is_empty() {
        let (check, rest) = postcard::take_from_bytes(suffix)?;
        ensure!(
            rest.is_empty(),
            "trailing data after worker compute provider check"
        );
        record.provider_check = check;
    }
    Ok(record)
}

/// The `activity_dispatch.input_data` every row is written with: an empty payload
/// list, one byte.
///
/// An activity's input lives only in its ActivityTaskScheduled event
/// (`activity-inputs-from-history`). The column is `NOT NULL`, so it stays, and no
/// read selects it, so a row an earlier release wrote, input and all, reads the
/// same.
pub fn empty_input_data() -> Result<Vec<u8>> {
    encode(&Payloads::default())
}

/// Serialize effective activity dispatch Priority.
pub fn encode_priority(priority: &Priority) -> Result<Vec<u8>> {
    encode(priority)
}

/// Deserialize effective activity dispatch Priority.
pub fn decode_priority(bytes: &[u8]) -> Result<Priority> {
    decode(bytes)
}

// Only an unreleased intermediate build requires an exact version 1
// payload. A separate version lets it skip the suffix and keep listing
// the namespace when a public token is present.
const DEPLOYMENT_TOKEN_VERSION: u8 = 2;

/// A separate public token always selects version 2. Without one, routes
/// use version 1 and a record without routes keeps just the frozen prefix.
/// Earlier readers reconstruct routing from the prefix for unknown versions.
pub fn encode_worker_deployment(record: &StoredWorkerDeployment) -> Result<Vec<u8>> {
    let routes = (!record.queue_routing.is_empty())
        .then(|| crate::api::QueueRoutingTable::pack(record))
        .transpose()?;
    let bytes = match (record.public_conflict_token, routes) {
        (Some(token), routes) => encode(&(record, DEPLOYMENT_TOKEN_VERSION, token, routes))?,
        (None, Some(routes)) => encode(&(record, crate::api::QUEUE_ROUTING_VERSION, routes))?,
        (None, None) => encode(record)?,
    };
    // Count the whole value, including the frozen prefix. Membership limits
    // bound counts, but names and user metadata also consume this column.
    ensure!(
        bytes.len() <= crate::write_budget::DSQL_MAX_VALUE_BYTES,
        crate::DeploymentTooLarge(format!(
            "worker deployment {} needs {} bytes, exceeding the DSQL value limit of {} bytes. Reduce version metadata or split task queues across deployments.",
            record.name.0,
            bytes.len(),
            crate::write_budget::DSQL_MAX_VALUE_BYTES
        ))
    );
    Ok(bytes)
}

/// A listing needs the queue memberships even when only the prefix is readable.
/// Never use this view for a single-record read or a write.
pub fn decode_listed_worker_deployment(bytes: &[u8]) -> Result<StoredWorkerDeployment> {
    read_deployment(bytes, true)
}

/// The suffix can change both the routes and the token returned to callers.
/// Treating an unfamiliar layout as absent would also lose it on the next CAS.
pub fn decode_worker_deployment(bytes: &[u8]) -> Result<StoredWorkerDeployment> {
    read_deployment(bytes, false)
}

fn read_deployment(bytes: &[u8], listing: bool) -> Result<StoredWorkerDeployment> {
    let (mut record, tail) = postcard::take_from_bytes::<StoredWorkerDeployment>(bytes)?;
    if let Some((&version, payload)) = tail.split_first() {
        let invalid = || {
            anyhow::anyhow!(
                "invalid queue routing or conflict token for deployment {} in namespace {:?}",
                record.name.0,
                record.namespace_id
            )
        };
        let routes = match version {
            crate::api::QUEUE_ROUTING_VERSION => Some(
                crate::codec::decode_exact::<crate::api::QueueRoutingTable>(payload)
                    .ok_or_else(invalid)?,
            ),
            DEPLOYMENT_TOKEN_VERSION => {
                let (token, routes) = crate::codec::decode_exact::<(
                    crate::ConflictToken,
                    Option<crate::api::QueueRoutingTable>,
                )>(payload)
                .ok_or_else(invalid)?;
                record.public_conflict_token = Some(token);
                routes
            }
            _ if listing => {
                // Leaving out the deployment makes its queues look unversioned.
                // A refresh can run every second, so remember just the last
                // suffix and write seen for each affected deployment.
                static WARNED: Mutex<BTreeMap<crate::DeploymentKey, (u8, crate::ConflictToken)>> =
                    Mutex::new(BTreeMap::new());
                let key = crate::DeploymentKey {
                    namespace_id: record.namespace_id,
                    deployment_name: record.name.clone(),
                };
                let state = (version, record.conflict_token);
                let previous = WARNED
                    .lock()
                    .expect("deployment warning lock poisoned")
                    .insert(key, state);
                if previous != Some(state) {
                    tracing::warn!(version, namespace = ?record.namespace_id, deployment = %record.name.0,
                        "Listing a worker deployment from its readable fields. Use a newer release to read or change its full routing and conflict token.");
                }
                None
            }
            _ => {
                return Err(UnknownStoredForm {
                    kind: "worker deployment suffix",
                    found: u32::from(version),
                }
                .into());
            }
        };
        if let Some(table) = routes {
            record.queue_routing = table.unpack(&record).ok_or_else(invalid)?;
        }
    }
    Ok(record)
}

/// Serialize one complete task-queue policy record.
pub fn encode_task_queue_config(record: &StoredTaskQueueConfig) -> Result<Vec<u8>> {
    validate_task_queue_config(record)?;
    encode(&TaskQueueConfigDocument {
        version: TASK_QUEUE_CONFIG_DOCUMENT_VERSION,
        namespace_id: record.namespace_id,
        task_queue: record.task_queue.clone(),
        kind: match record.kind {
            StoredTaskQueueConfigKind::Workflow => 1,
            StoredTaskQueueConfigKind::Activity => 2,
            StoredTaskQueueConfigKind::Nexus => 3,
        },
        revision: record.revision,
        queue_rate_limit: record.queue_rate_limit,
        queue_rate_limit_metadata: record.queue_rate_limit_metadata.clone(),
        fairness_key_rate_limit_default: record.fairness_key_rate_limit_default,
        fairness_key_rate_limit_metadata: record.fairness_key_rate_limit_metadata.clone(),
        fairness_weight_overrides: record.fairness_weight_overrides.clone(),
    })
}

/// Deserialize and validate one complete task-queue policy record.
pub fn decode_task_queue_config(bytes: &[u8]) -> Result<StoredTaskQueueConfig> {
    // The version comes before anything that a later layout could move.
    let (version, _) = postcard::take_from_bytes::<u32>(bytes)?;
    if version != TASK_QUEUE_CONFIG_DOCUMENT_VERSION {
        return Err(crate::codec::unsupported_version(
            "task-queue configuration document",
            version,
            TASK_QUEUE_CONFIG_DOCUMENT_VERSION,
        ));
    }
    let document: TaskQueueConfigDocument = decode(bytes)?;
    let kind = match document.kind {
        1 => StoredTaskQueueConfigKind::Workflow,
        2 => StoredTaskQueueConfigKind::Activity,
        3 => StoredTaskQueueConfigKind::Nexus,
        value => bail!("invalid stored task-queue kind {value}"),
    };
    let record = StoredTaskQueueConfig {
        namespace_id: document.namespace_id,
        task_queue: document.task_queue,
        kind,
        revision: document.revision,
        queue_rate_limit: document.queue_rate_limit,
        queue_rate_limit_metadata: document.queue_rate_limit_metadata,
        fairness_key_rate_limit_default: document.fairness_key_rate_limit_default,
        fairness_key_rate_limit_metadata: document.fairness_key_rate_limit_metadata,
        fairness_weight_overrides: document.fairness_weight_overrides,
    };
    validate_task_queue_config(&record)?;
    Ok(record)
}

fn validate_task_queue_config(record: &StoredTaskQueueConfig) -> Result<()> {
    ensure!(
        record.revision > 0,
        "stored task-queue configuration revision must be positive"
    );
    for (label, rate) in [
        ("queue rate", record.queue_rate_limit),
        (
            "fairness-key default rate",
            record.fairness_key_rate_limit_default,
        ),
    ] {
        if let Some(rate) = rate {
            ensure!(
                rate.is_finite() && rate >= 0.0,
                "stored task-queue {label} must be finite and non-negative"
            );
        }
    }
    for (key, weight) in &record.fairness_weight_overrides {
        ensure!(
            !key.is_empty() && key.len() <= 64,
            "stored task-queue fairness key has invalid encoded length"
        );
        ensure!(
            weight.is_finite() && *weight > 0.0,
            "stored task-queue fairness weight for {key:?} must be finite and positive"
        );
    }
    Ok(())
}

/// Serialize one complete namespace record in the document version that `forms`
/// allows. `stored` is the document that a replacement finds.
///
/// # Errors
///
/// [`crate::UpgradeNotFinished`] when the record has no older document and an
/// earlier node may be left.
pub fn encode_namespace(
    forms: crate::SharedForms,
    record: &StoredNamespace,
    stored: Option<&[u8]>,
) -> Result<Vec<u8>> {
    crate::namespace::encode_namespace_for(forms, record, stored)
}

/// Deserialize and validate one namespace record of either document version.
pub fn decode_namespace(bytes: &[u8]) -> Result<StoredNamespace> {
    crate::namespace::decode_namespace_document(bytes)
}

/// Serialize one namespace Workflow Rule record.
pub fn encode_workflow_rule(record: &WorkflowRuleRecord) -> Result<Vec<u8>> {
    encode(record)
}

/// Deserialize one namespace Workflow Rule record.
pub fn decode_workflow_rule(bytes: &[u8]) -> Result<WorkflowRuleRecord> {
    decode(bytes)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::{BacklogPayload, ProjectionContext};
    use proptest::prelude::*;
    use time::OffsetDateTime;
    use tokeira_kernel::{HistoryEvent, HistoryEventKind};
    use tokeira_types::{
        ArchetypeId, ExecutionStatus, LogicalTaskSeq, Memo, NamespaceId, Payload, RunId, RunKey,
        SearchAttributes, TaskQueueName, VisibilityLifecycleState, WorkflowId, WorkflowType,
    };
    use uuid::Uuid;

    use super::*;

    #[test]
    fn dispatch_rows_write_an_empty_input_of_one_byte() {
        assert_eq!(empty_input_data().unwrap(), [0]);
        assert_eq!(
            decode::<Payloads>(&empty_input_data().unwrap()).unwrap(),
            Payloads::default()
        );
    }

    // Encoded by `encode_history_events` at f27ee1d9, before the append-only
    // started-event V2 variant existed. Keeping literal bytes avoids a shadow
    // legacy type that could accidentally evolve with the production enum.
    const LEGACY_WORKFLOW_EXECUTION_STARTED_V1: &[u8] = &[
        1, 2, 228, 30, 1, 0, 0, 0, 0, 0, 0, 0, 0, 16, 102, 105, 120, 116, 117, 114, 101, 45, 119,
        111, 114, 107, 102, 108, 111, 119, 13, 102, 105, 120, 116, 117, 114, 101, 45, 113, 117,
        101, 117, 101, 0, 0, 0, 0, 15, 102, 105, 120, 116, 117, 114, 101, 45, 114, 101, 113, 117,
        101, 115, 116, 14, 102, 105, 120, 116, 117, 114, 101, 45, 119, 111, 114, 107, 101, 114, 0,
        0, 0, 0, 1, 0, 0, 20, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    ];

    // A TKHB batch of three update events in the forms that hold an update's
    // id, name and arguments only: admitted at event 5, accepted at 8 and
    // completed at 9. Literal bytes, for the reason given above.
    const UPDATE_EVENTS_WITHOUT_THE_REQUEST: &[u8] = &[
        194, 144, 173, 162, 5, 3, 10, 206, 31, 190, 2, 22, 13, 20, 0, 0, 0, 0, 56, 16, 102, 105,
        120, 116, 117, 114, 101, 45, 97, 100, 109, 105, 116, 116, 101, 100, 15, 102, 105, 120, 116,
        117, 114, 101, 45, 104, 97, 110, 100, 108, 101, 114, 1, 12, 102, 105, 120, 116, 117, 114,
        101, 45, 97, 114, 103, 115, 0, 0, 16, 206, 31, 190, 2, 22, 13, 20, 0, 0, 0, 0, 46, 14, 102,
        105, 120, 116, 117, 114, 101, 45, 117, 112, 100, 97, 116, 101, 15, 102, 105, 120, 116, 117,
        114, 101, 45, 104, 97, 110, 100, 108, 101, 114, 1, 12, 102, 105, 120, 116, 117, 114, 101,
        45, 97, 114, 103, 115, 0, 0, 12, 18, 206, 31, 190, 2, 22, 13, 20, 0, 0, 0, 0, 54, 14, 102,
        105, 120, 116, 117, 114, 101, 45, 117, 112, 100, 97, 116, 101, 15, 102, 105, 120, 116, 117,
        114, 101, 45, 104, 97, 110, 100, 108, 101, 114, 16, 0, 1, 12, 102, 105, 120, 116, 117, 114,
        101, 45, 97, 114, 103, 115, 0, 0,
    ];

    // A TKH2 batch, as builds between 0.9.1 and this release wrote it, of five
    // update events in the forms that hold the admitted
    // request and the worker's identity: admitted with a whole request at
    // event 10, accepted with that request at 11, accepted without a request
    // at 12, completed at 13, and admitted with a request that has neither
    // header nor arguments at 14. Literal bytes, for the reason given above.
    const UPDATE_EVENTS_WITH_THE_REQUEST: &[u8] = &[
        178, 144, 173, 162, 5, 5, 20, 206, 31, 190, 2, 22, 13, 20, 0, 0, 0, 0, 66, 14, 102, 105,
        120, 116, 117, 114, 101, 45, 117, 112, 100, 97, 116, 101, 14, 102, 105, 120, 116, 117, 114,
        101, 45, 99, 108, 105, 101, 110, 116, 15, 102, 105, 120, 116, 117, 114, 101, 45, 104, 97,
        110, 100, 108, 101, 114, 1, 1, 11, 102, 105, 120, 116, 117, 114, 101, 45, 107, 101, 121, 5,
        118, 97, 108, 117, 101, 0, 0, 1, 1, 12, 102, 105, 120, 116, 117, 114, 101, 45, 97, 114,
        103, 115, 0, 0, 15, 102, 105, 120, 116, 117, 114, 101, 45, 114, 101, 113, 117, 101, 115,
        116, 1, 3, 1, 2, 3, 2, 2, 4, 5, 0, 1, 22, 206, 31, 190, 2, 22, 13, 20, 0, 0, 0, 0, 65, 14,
        102, 105, 120, 116, 117, 114, 101, 45, 117, 112, 100, 97, 116, 101, 15, 102, 105, 120, 116,
        117, 114, 101, 45, 104, 97, 110, 100, 108, 101, 114, 12, 1, 14, 102, 105, 120, 116, 117,
        114, 101, 45, 117, 112, 100, 97, 116, 101, 14, 102, 105, 120, 116, 117, 114, 101, 45, 99,
        108, 105, 101, 110, 116, 15, 102, 105, 120, 116, 117, 114, 101, 45, 104, 97, 110, 100, 108,
        101, 114, 1, 1, 11, 102, 105, 120, 116, 117, 114, 101, 45, 107, 101, 121, 5, 118, 97, 108,
        117, 101, 0, 0, 1, 1, 12, 102, 105, 120, 116, 117, 114, 101, 45, 97, 114, 103, 115, 0, 0,
        15, 102, 105, 120, 116, 117, 114, 101, 45, 114, 101, 113, 117, 101, 115, 116, 1, 3, 1, 2,
        3, 2, 2, 4, 5, 0, 24, 206, 31, 190, 2, 22, 13, 20, 0, 0, 0, 0, 65, 16, 102, 105, 120, 116,
        117, 114, 101, 45, 97, 100, 109, 105, 116, 116, 101, 100, 15, 102, 105, 120, 116, 117, 114,
        101, 45, 104, 97, 110, 100, 108, 101, 114, 12, 0, 26, 206, 31, 190, 2, 22, 13, 20, 0, 0, 0,
        0, 67, 14, 102, 105, 120, 116, 117, 114, 101, 45, 117, 112, 100, 97, 116, 101, 14, 102,
        105, 120, 116, 117, 114, 101, 45, 119, 111, 114, 107, 101, 114, 15, 102, 105, 120, 116,
        117, 114, 101, 45, 104, 97, 110, 100, 108, 101, 114, 16, 0, 1, 12, 102, 105, 120, 116, 117,
        114, 101, 45, 97, 114, 103, 115, 0, 0, 28, 206, 31, 190, 2, 22, 13, 20, 0, 0, 0, 0, 66, 12,
        102, 105, 120, 116, 117, 114, 101, 45, 98, 97, 114, 101, 0, 15, 102, 105, 120, 116, 117,
        114, 101, 45, 104, 97, 110, 100, 108, 101, 114, 0, 0, 0, 0, 0, 0,
    ];

    #[test]
    fn update_events_without_the_request_decode_and_the_current_forms_round_trip() {
        // Feature: v132-lifecycle-fidelity, Property 25: update event forms
        // The earlier forms decode to the events they were written as, and the
        // forms that carry the request and the worker's identity round-trip.
        let args = Payloads(vec![Payload::new(b"fixture-args".to_vec())]);
        let fixture_run = RunKey(Uuid::from_u128(1));
        let decoded =
            decode_history_events(fixture_run, UPDATE_EVENTS_WITHOUT_THE_REQUEST).unwrap();
        assert!(
            decoded
                .iter()
                .all(|event| event.event_group_markers.is_empty() && event.user_metadata.is_none())
        );
        assert_eq!(
            decoded
                .iter()
                .map(|event| (event.event_id, event.kind.clone()))
                .collect::<Vec<_>>(),
            vec![
                (
                    5,
                    HistoryEventKind::WorkflowExecutionUpdateAdmitted {
                        update_id: "fixture-admitted".into(),
                        update_name: "fixture-handler".into(),
                        input: args.clone(),
                    }
                ),
                (
                    8,
                    HistoryEventKind::WorkflowExecutionUpdateAccepted {
                        update_id: "fixture-update".into(),
                        update_name: "fixture-handler".into(),
                        input: args.clone(),
                        accepted_request_sequencing_event_id: 6,
                    }
                ),
                (
                    9,
                    HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
                        update_id: "fixture-update".into(),
                        update_name: "fixture-handler".into(),
                        accepted_event_id: 8,
                        outcome: tokeira_kernel::UpdateEventOutcome::Success(args.clone()),
                    }
                ),
            ]
        );
        // Rewriting TKHB selects TKH2 with the very same positional payload.
        assert_eq!(
            &encode_history_events(&decoded).unwrap()[5..],
            &UPDATE_EVENTS_WITHOUT_THE_REQUEST[5..]
        );

        let request = tokeira_kernel::AdmittedUpdateRequest {
            update_id: "fixture-update".into(),
            identity: "fixture-client".into(),
            update_name: "fixture-handler".into(),
            header: Some(tokeira_types::Headers(
                [("fixture-key".to_string(), Payload::new(b"value".to_vec()))].into(),
            )),
            input: Some(args.clone()),
            request_id: "fixture-request".into(),
            completion_callbacks: vec![vec![1, 2, 3]],
            links: vec![vec![4, 5], Vec::new()],
        };
        let happened_at = decoded[0].happened_at;
        let current: Vec<HistoryEvent> = [
            HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
                request: request.clone(),
                origin: tokeira_kernel::UpdateAdmittedOrigin::Reapply,
            },
            HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                update_id: "fixture-update".into(),
                update_name: "fixture-handler".into(),
                accepted_request_sequencing_event_id: 6,
                accepted_request: Some(request),
            },
            HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                update_id: "fixture-admitted".into(),
                update_name: "fixture-handler".into(),
                accepted_request_sequencing_event_id: 6,
                accepted_request: None,
            },
            HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                update_id: "fixture-update".into(),
                identity: "fixture-worker".into(),
                update_name: "fixture-handler".into(),
                accepted_event_id: 8,
                outcome: tokeira_kernel::UpdateEventOutcome::Success(args),
            },
            // A request that carries nothing optional: no header and no
            // arguments field.
            HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
                request: tokeira_kernel::AdmittedUpdateRequest {
                    update_id: "fixture-bare".into(),
                    update_name: "fixture-handler".into(),
                    ..Default::default()
                },
                origin: tokeira_kernel::UpdateAdmittedOrigin::Unspecified,
            },
        ]
        .into_iter()
        .zip(10..)
        .map(|(kind, event_id)| HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id,
            happened_at,
            kind,
        })
        .collect();
        // The bytes pin each form's position in the event enum and the order
        // of the request's fields, which postcard encodes by position.
        assert_eq!(
            decode_history_events(fixture_run, UPDATE_EVENTS_WITH_THE_REQUEST).unwrap(),
            current
        );
        // What is written now has the request behind the events, and its
        // arguments once.
        let encoded = crate::codec::tests::encoded(&current);
        let args = b"fixture-args";
        let copies = encoded.windows(args.len()).filter(|bytes| bytes == args);
        assert_eq!(copies.count(), 3);
    }

    #[test]
    fn legacy_empty_projection_ops_data_is_postcard_empty_sequence() {
        let decoded: Vec<()> = decode(LEGACY_EMPTY_PROJECTION_OPS_DATA).unwrap();
        assert!(decoded.is_empty());
        assert_eq!(encode(&decoded).unwrap(), LEGACY_EMPTY_PROJECTION_OPS_DATA);
    }

    #[test]
    fn legacy_workflow_started_fixture_decodes_and_v2_round_trips() {
        // Feature: edge-eager-dispatch, Property 7: Legacy started-event decoding.
        // The immediate pre-Tier-3.18 bytes remain readable as non-eager V1,
        // while the appended V2 shape durably round-trips an accepted marker.
        // The fixture is a bare pre-envelope batch: the enum variant is decoded
        // under a TKHB prefix, and the enveloped decoder must refuse the bare bytes
        // rather than misread them (continue-as-new-advice, Requirement 10.3).
        let fixture_run = RunKey(Uuid::from_u128(1));
        let refused = decode_history_events(fixture_run, LEGACY_WORKFLOW_EXECUTION_STARTED_V1)
            .unwrap_err()
            .downcast::<BlobFormatError>()
            .unwrap();
        assert_eq!(refused.kind, "history_batch.events_data");
        assert_eq!(
            refused.observed, 1,
            "a bare one-event batch leads with its count"
        );
        let enveloped = [
            &[194, 144, 173, 162, 5][..],
            LEGACY_WORKFLOW_EXECUTION_STARTED_V1,
        ]
        .concat();
        let mut decoded = decode_history_events(fixture_run, &enveloped).unwrap();
        assert_eq!(decoded.len(), 1);
        let legacy = decoded.pop().unwrap();
        assert!(matches!(
            &legacy.kind,
            HistoryEventKind::WorkflowExecutionStarted { .. }
        ));
        assert!(!legacy.kind.eager_execution_accepted());

        let HistoryEvent {
            event_id,
            happened_at,
            kind:
                HistoryEventKind::WorkflowExecutionStarted {
                    workflow_type,
                    task_queue,
                    input,
                    header,
                    memo,
                    search_attributes,
                    request_id,
                    identity,
                    continued_execution_run_id,
                    first_execution_run_id,
                    retry_policy,
                    initiator,
                    attempt,
                    workflow_execution_timeout,
                    workflow_run_timeout,
                    workflow_task_timeout,
                    parent_workflow_id,
                    parent_run_id,
                    parent_namespace_id,
                    parent_namespace_name,
                    parent_initiated_event_id,
                    root_workflow_id,
                    root_run_id,
                    original_execution_run_id,
                    continued_failure,
                    last_completion_result,
                    cron_schedule,
                    workflow_start_delay,
                    completion_callbacks,
                    user_metadata,
                    links,
                    priority,
                    versioning_info,
                    worker_deployment_name,
                },
            ..
        } = legacy
        else {
            unreachable!("legacy fixture kind was asserted above")
        };
        let current = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id,
            happened_at,
            kind: HistoryEventKind::WorkflowExecutionStartedV2 {
                inherited_build_id: None,
                source_version_stamp: None,
                workflow_type,
                task_queue,
                input,
                header,
                memo,
                search_attributes,
                request_id,
                identity,
                continued_execution_run_id,
                first_execution_run_id,
                retry_policy,
                initiator,
                attempt,
                workflow_execution_timeout,
                workflow_run_timeout,
                workflow_task_timeout,
                parent_workflow_id,
                parent_run_id,
                parent_namespace_id,
                parent_namespace_name,
                parent_initiated_event_id,
                root_workflow_id,
                root_run_id,
                original_execution_run_id,
                continued_failure,
                last_completion_result,
                cron_schedule,
                workflow_start_delay,
                completion_callbacks,
                user_metadata,
                links,
                priority,
                versioning_info,
                worker_deployment_name,
                eager_execution_accepted: true,
            },
        };
        let encoded = encode_history_events(std::slice::from_ref(&current)).unwrap();
        let round_trip = decode_history_events(fixture_run, &encoded).unwrap();
        assert_eq!(round_trip, vec![current]);
        assert!(round_trip[0].kind.eager_execution_accepted());
    }

    proptest! {
        #[test]
        fn projection_context_round_trips(ctx in arb_projection_context()) {
            let encoded = encode_projection_context(&ctx).unwrap();
            let decoded = decode_projection_context(&encoded).unwrap();
            prop_assert_eq!(decoded, ctx);
        }

        #[test]
        fn memo_round_trips(memo in arb_memo()) {
            let encoded = encode(&memo).unwrap();
            let decoded = decode::<Memo>(&encoded).unwrap();
            prop_assert_eq!(decoded, memo);
        }

        // Feature: task-queue-priority-fairness, Property 8
        #[test]
        fn backlog_payload_round_trips(
            logical_seq in 1u64..1_000_000,
            priority in prop::option::of(
                (0i32..100, "[a-z]{0,12}", 0.0f32..1000.0).prop_map(
                    |(priority_key, fairness_key, fairness_weight)| Priority {
                        priority_key,
                        fairness_key,
                        fairness_weight,
                    },
                ),
            ),
        ) {
            let payload = BacklogPayload::Workflow {
                logical_seq: LogicalTaskSeq(logical_seq),
            };
            let encoded = encode_backlog_payload(&payload, priority.as_ref()).unwrap();
            let decoded = decode_backlog_payload(&encoded).unwrap();
            prop_assert_eq!(decoded, (payload, priority));
        }

        // Feature: configuration-policy, Property 10: task-queue codec equivalence
        #[test]
        fn task_queue_config_round_trips(
            namespace in any::<u128>(),
            queue in "[a-z][a-z0-9_-]{0,24}",
            kind in 0u8..3,
            revision in 1u64..1_000_000,
            queue_rate in prop::option::of(0.0f32..10_000.0),
            queue_metadata in prop::option::of(("[a-z]{0,12}", "[a-z]{0,12}", -1_000_000i64..1_000_000)),
            fairness_rate in prop::option::of(0.0f32..10_000.0),
            fairness_metadata in prop::option::of(("[a-z]{0,12}", "[a-z]{0,12}", -1_000_000i64..1_000_000)),
            weights in proptest::collection::btree_map("[a-z]{1,12}", 0.001f32..1000.0, 0..24),
        ) {
            let metadata = |value: Option<(String, String, i64)>| {
                value.map(|(reason, update_identity, seconds)| StoredTaskQueueConfigMetadata {
                    reason,
                    update_identity,
                    update_time: OffsetDateTime::from_unix_timestamp(seconds).unwrap(),
                })
            };
            let record = StoredTaskQueueConfig {
                namespace_id: NamespaceId(Uuid::from_u128(namespace)),
                task_queue: TaskQueueName(queue),
                kind: match kind {
                    0 => StoredTaskQueueConfigKind::Workflow,
                    1 => StoredTaskQueueConfigKind::Activity,
                    _ => StoredTaskQueueConfigKind::Nexus,
                },
                revision,
                queue_rate_limit: queue_rate,
                queue_rate_limit_metadata: metadata(queue_metadata),
                fairness_key_rate_limit_default: fairness_rate,
                fairness_key_rate_limit_metadata: metadata(fairness_metadata),
                fairness_weight_overrides: weights,
            };

            let encoded = encode_task_queue_config(&record).unwrap();
            let decoded = decode_task_queue_config(&encoded).unwrap();
            prop_assert_eq!(decoded, record);
        }
    }

    #[test]
    fn a_numbered_document_is_unknown_only_above_its_version() {
        let unknown =
            |error: anyhow::Error| UnknownStoredForm::in_chain(&error).map(|form| form.found);
        let compute = |bytes: &[u8]| decode_worker_compute_controller(bytes).unwrap_err();
        let config = |bytes: &[u8]| decode_task_queue_config(bytes).unwrap_err();
        assert_eq!(unknown(compute(&[3])), Some(3));
        assert_eq!(
            unknown(config(&[TASK_QUEUE_CONFIG_DOCUMENT_VERSION as u8 + 1])),
            Some(TASK_QUEUE_CONFIG_DOCUMENT_VERSION + 1)
        );
        for damaged in [&[][..], &[0], &[1]] {
            assert_eq!(unknown(compute(damaged)), None);
            assert_eq!(unknown(config(damaged)), None);
        }
    }

    #[test]
    fn task_queue_config_codec_rejects_bad_kind_revision_and_truncation() {
        let document = TaskQueueConfigDocument {
            version: TASK_QUEUE_CONFIG_DOCUMENT_VERSION,
            namespace_id: NamespaceId(Uuid::from_u128(1)),
            task_queue: TaskQueueName("queue".to_owned()),
            kind: 99,
            revision: 1,
            queue_rate_limit: None,
            queue_rate_limit_metadata: None,
            fairness_key_rate_limit_default: None,
            fairness_key_rate_limit_metadata: None,
            fairness_weight_overrides: BTreeMap::new(),
        };
        let bad_kind = encode(&document).unwrap();
        assert!(
            decode_task_queue_config(&bad_kind)
                .unwrap_err()
                .to_string()
                .contains("invalid stored task-queue kind")
        );

        let zero_revision = TaskQueueConfigDocument {
            kind: 1,
            revision: 0,
            ..document
        };
        let zero_revision = encode(&zero_revision).unwrap();
        assert!(
            decode_task_queue_config(&zero_revision)
                .unwrap_err()
                .to_string()
                .contains("revision must be positive")
        );
        assert!(decode_task_queue_config(&zero_revision[..zero_revision.len() / 2]).is_err());
    }

    #[test]
    fn pre_priority_backlog_payload_bytes_decode_with_absent_priority() {
        let payload = BacklogPayload::Workflow {
            logical_seq: LogicalTaskSeq(17),
        };
        let old_bytes = encode(&payload).unwrap();

        assert_eq!(decode_backlog_payload(&old_bytes).unwrap(), (payload, None));
    }

    prop_compose! {
        fn arb_payload()(bytes in proptest::collection::vec(any::<u8>(), 0..64)) -> Payload {
            Payload::new(bytes)
        }
    }

    prop_compose! {
        fn arb_memo()(
            entries in proptest::collection::btree_map("[a-z][a-z0-9_]{0,12}", arb_payload(), 0..8),
        ) -> Memo {
            Memo(entries)
        }
    }

    fn arb_execution_status() -> impl Strategy<Value = ExecutionStatus> {
        prop_oneof![
            Just(ExecutionStatus::Running),
            Just(ExecutionStatus::Paused),
            Just(ExecutionStatus::Completed),
            Just(ExecutionStatus::Failed),
            Just(ExecutionStatus::Cancelled),
            Just(ExecutionStatus::Terminated),
            Just(ExecutionStatus::ContinuedAsNew),
            Just(ExecutionStatus::TimedOut),
        ]
    }

    prop_compose! {
        fn arb_timestamp()(seconds in -1_000_000i64..1_000_000) -> OffsetDateTime {
            OffsetDateTime::from_unix_timestamp(seconds).unwrap()
        }
    }

    prop_compose! {
        fn arb_projection_context()(
            namespace in any::<u128>(),
            workflow in "[a-z][a-z0-9-]{0,24}",
            run_id in any::<u128>(),
            workflow_type in "[a-z][a-z0-9_]{0,24}",
            task_queue in "[a-z][a-z0-9_]{0,24}",
            execution_status in arb_execution_status(),
            start_time in arb_timestamp(),
            execution_time in proptest::option::of(arb_timestamp()),
            close_time in proptest::option::of(arb_timestamp()),
            history_length in 0i64..10_000,
            execution_duration in proptest::option::of(0i64..10_000),
            state_transition_count in 0i64..10_000,
            history_size_bytes in 0i64..10_000,
            parent_workflow in proptest::option::of("[a-z][a-z0-9-]{0,24}"),
            parent_run in proptest::option::of(any::<u128>()),
            root_workflow in proptest::option::of("[a-z][a-z0-9-]{0,24}"),
            root_run in proptest::option::of(any::<u128>()),
        ) -> ProjectionContext {
            ProjectionContext {
                archetype_id: ArchetypeId::WORKFLOW,
                namespace_id: NamespaceId(Uuid::from_u128(namespace)),
                business_id: workflow.clone(),
                authority_epoch: 0,
                status_keyword: format!("{execution_status:?}"),
                lifecycle_state: if execution_status.is_open() {
                    VisibilityLifecycleState::Open
                } else {
                    VisibilityLifecycleState::Closed
                },
                workflow_id: WorkflowId(workflow),
                run_id: RunId(Uuid::from_u128(run_id)),
                workflow_type: WorkflowType(workflow_type),
                task_queue: TaskQueueName(task_queue),
                execution_status,
                start_time,
                update_time: close_time.unwrap_or(start_time),
                execution_time,
                close_time,
                history_length,
                execution_duration,
                state_transition_count,
                transition_count: state_transition_count,
                history_size_bytes,
                parent_workflow_id: parent_workflow.map(WorkflowId),
                parent_run_id: parent_run.map(|run_id| RunId(Uuid::from_u128(run_id))),
                root_workflow_id: root_workflow.map(WorkflowId),
                root_run_id: root_run.map(|run_id| RunId(Uuid::from_u128(run_id))),
                search_attr_generation: state_transition_count as u64,
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
            }
        }
    }
}
