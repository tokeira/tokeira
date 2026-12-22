//! Converts kernel `HistoryEvent` values into proto-encoded bytes for the
//! Temporal wire format.
//!
//! The kernel stores events in its own domain types; this serializer is the
//! single place where those types are mapped to the upstream proto `History`
//! message that SDKs expect. Many proto attribute structs use
//! `..Default::default()` because the kernel does not yet carry the full set
//! of upstream fields (e.g. chained `Failure.cause`, `stack_trace`,
//! `failure_info` variants). See
//! `.kiro/specs/edge-complete-implementation/reference/proto-field-audit.md` §3
//! for the complete gap inventory.

// History attribute structs carry fields Temporal has deprecated but still ships on
// the wire (e.g. `*EventAttributes::control`, `ContinuedAsNew::failure`); mirroring
// them is required for v1.31.0 history compatibility.
#![allow(deprecated)]

use std::collections::BTreeMap;

use prost::Message;
use tokeira_kernel::{
    command::{FieldChange, MemoPatch, SearchAttributesPatch},
    event::{
        AdmittedUpdateRequest, EventGroupMarker, HistoryEvent, HistoryEventKind,
        UpdateAdmittedOrigin,
    },
    state::{
        ContinueAsNewVersioningBehavior, VersionTarget, VersioningBehavior, VersioningOverride,
        WorkerDeploymentVersionRef, WorkflowVersioningInfo,
    },
};
use tokeira_proto::{
    conversions::common::{
        headers_from_domain, headers_to_domain, payload_from_domain, payload_to_failure,
        payload_to_optional_failure, payloads_from_domain, payloads_to_domain,
        search_attr_value_for_write, task_queue_from_domain, to_opt_proto_duration,
        to_proto_duration, to_proto_timestamp,
    },
    enums, history,
    public::temporal::api::{
        deployment::v1 as deployment_proto, sdk::v1::event_group_marker as marker,
        update::v1 as proto_update, workflow::v1 as workflow_proto,
    },
};
use tokeira_types::EventPrincipal;

/// The protobuf encoding of each message, in order: how an update's callbacks
/// and links are kept in an [`AdmittedUpdateRequest`].
pub(crate) fn encode_each<M: Message>(messages: &[M]) -> Vec<Vec<u8>> {
    messages.iter().map(Message::encode_to_vec).collect()
}

/// The messages [`encode_each`] encoded, for the update `update_id`. The edge
/// writes every stored encoding with `encode_each` from a decoded message, so
/// each decodes. An embedder can hand the runtime other bytes; an entry that
/// does not decode is left out of the rendered request, with a warning that
/// names the update, since the rendering has no error path.
fn decode_each<M: Message + Default>(update_id: &str, field: &str, encoded: &[Vec<u8>]) -> Vec<M> {
    encoded
        .iter()
        .enumerate()
        .filter_map(|(index, bytes)| match M::decode(bytes.as_slice()) {
            Ok(message) => Some(message),
            Err(error) => {
                tracing::warn!(
                    update_id,
                    field,
                    index,
                    %error,
                    "an update request's stored entry does not decode and is left out of the \
                     rendered request"
                );
                None
            }
        })
        .collect()
}

/// An admitted update's request as `temporal.api.update.v1.Request`.
///
/// The worker's update message, the accepted event's `accepted_request` and
/// the admitted event's `request` are all this one rendering of the one stored
/// request, so the request a worker received is the request an SDK rebuilds
/// from history (`service/history/workflow/update/update.go:563-591, 625-647`;
/// `service/history/historybuilder/event_factory.go:432-474 @ v1.32.0`).
pub(crate) fn update_request_to_proto(request: &AdmittedUpdateRequest) -> proto_update::Request {
    proto_update::Request {
        request_id: request.request_id.clone(),
        completion_callbacks: decode_each(
            &request.update_id,
            "completion_callbacks",
            &request.completion_callbacks,
        ),
        links: decode_each(&request.update_id, "links", &request.links),
        meta: Some(proto_update::Meta {
            update_id: request.update_id.clone(),
            identity: request.identity.clone(),
        }),
        input: Some(proto_update::Input {
            header: request.header.as_ref().map(headers_from_domain),
            name: request.update_name.clone(),
            args: request.input.as_ref().map(payloads_from_domain),
        }),
    }
}

/// The request a worker echoed in an acceptance, as the request to record for
/// an update the owner no longer holds. `update_id` is the message's protocol
/// instance id, which v1.32.0 takes as the rebuilt update's id
/// (`TryResurrect`, `service/history/workflow/update/registry.go:238-281
/// @ v1.32.0`).
///
/// Deviation: v1.32.0 keeps the echoed request untouched, its `meta`
/// included. Here the stored request's `meta.update_id` is the message's
/// protocol instance id, and an absent `meta` or `input` is rendered present,
/// so an echo that names another id or leaves either out is not recorded as
/// echoed. A reset reapplies the update under the id its events carry.
pub(crate) fn update_request_from_proto(
    update_id: &str,
    request: &proto_update::Request,
) -> AdmittedUpdateRequest {
    let input = request.input.as_ref();
    AdmittedUpdateRequest {
        update_id: update_id.to_string(),
        identity: request
            .meta
            .as_ref()
            .map(|meta| meta.identity.clone())
            .unwrap_or_default(),
        update_name: input.map(|input| input.name.clone()).unwrap_or_default(),
        header: input
            .and_then(|input| input.header.as_ref())
            .map(headers_to_domain),
        input: input
            .and_then(|input| input.args.as_ref())
            .map(payloads_to_domain),
        request_id: request.request_id.clone(),
        completion_callbacks: encode_each(&request.completion_callbacks),
        links: encode_each(&request.links),
    }
}

/// Serialize a slice of kernel history events into
/// proto-encoded bytes representing a
/// `temporal.api.history.v1.History` message.
pub fn serialize_history(events: &[HistoryEvent]) -> Vec<u8> {
    history_to_proto(events).encode_to_vec()
}

/// Serialize history with server-computed event attribution.
///
/// The two slices must be index-aligned; storage enforces that invariant when
/// decoding each batch and the edge preserves it while filtering/paging.
pub fn serialize_history_with_principals(
    events: &[HistoryEvent],
    principals: &[Option<EventPrincipal>],
) -> Vec<u8> {
    debug_assert_eq!(events.len(), principals.len());
    history::History {
        events: events
            .iter()
            .zip(principals)
            .map(|(event, principal)| {
                history_event_to_proto_with_principal(event, principal.as_ref())
            })
            .collect(),
    }
    .encode_to_vec()
}

/// Return the public protobuf-encoded size of a complete history.
///
/// Temporal v1.31.0 reads `WorkflowExecutionInfo.history_size_bytes` from a
/// denormalized execution-statistics counter (`service/history/api/
/// describeworkflow/api.go:126 @ v1.31.0`). Tokeira derives the value from
/// authoritative committed history on Describe instead, using the same public
/// representation returned by `GetWorkflowExecutionHistory` so the count is
/// meaningful to clients rather than tied to an internal storage codec.
/// Map a kernel reason to its public enum value
/// (`proto/upstream/temporal/api/enums/v1/workflow.proto:208-226`).
fn suggest_continue_as_new_reason_to_proto(
    reason: tokeira_kernel::SuggestContinueAsNewReason,
) -> tokeira_proto::enums::SuggestContinueAsNewReason {
    use tokeira_kernel::SuggestContinueAsNewReason as Kernel;
    use tokeira_proto::enums::SuggestContinueAsNewReason as Proto;
    match reason {
        Kernel::HistorySizeTooLarge => Proto::HistorySizeTooLarge,
        Kernel::TooManyHistoryEvents => Proto::TooManyHistoryEvents,
        Kernel::TooManyUpdates => Proto::TooManyUpdates,
    }
}

pub fn serialized_history_size_bytes(events: &[HistoryEvent]) -> i64 {
    i64::try_from(history_to_proto(events).encoded_len()).unwrap_or(i64::MAX)
}

fn deletion_payload() -> proto_common::Payload {
    proto_common::Payload {
        metadata: BTreeMap::from([("encoding".to_string(), b"json/plain".to_vec())]),
        data: b"null".to_vec(),
        external_payloads: Vec::new(),
    }
}

fn memo_patch_to_proto(patch: &MemoPatch) -> proto_common::Memo {
    proto_common::Memo {
        fields: patch
            .0
            .iter()
            .filter_map(|(key, change)| match change {
                FieldChange::Unchanged => None,
                FieldChange::Set(payload) => Some((key.clone(), payload_from_domain(payload))),
                FieldChange::Clear => Some((key.clone(), deletion_payload())),
            })
            .collect(),
    }
}

/// Upsert history carries the command, including explicit clears. A set must
/// survive replay even when its list has no elements
/// (service/history/historybuilder/event_factory.go:723-734 @ v1.32.0).
pub(crate) fn search_attributes_patch_to_proto(
    patch: &SearchAttributesPatch,
) -> proto_common::SearchAttributes {
    proto_common::SearchAttributes {
        indexed_fields: patch
            .0
            .iter()
            .filter_map(|(key, change)| match change {
                FieldChange::Unchanged => None,
                FieldChange::Set(value) => Some((key.clone(), search_attr_value_for_write(value))),
                FieldChange::Clear => Some((key.clone(), deletion_payload())),
            })
            .collect(),
    }
}

fn history_to_proto(events: &[HistoryEvent]) -> history::History {
    history::History {
        events: events.iter().map(history_event_to_proto).collect(),
    }
}

/// Convert a single kernel `HistoryEvent` to its proto
/// representation.
pub fn history_event_to_proto(event: &HistoryEvent) -> history::HistoryEvent {
    history_event_to_proto_with_principal(event, None)
}

/// Convert one kernel event and its durable attribution to public history.
pub fn history_event_to_proto_with_principal(
    event: &HistoryEvent,
    principal: Option<&EventPrincipal>,
) -> history::HistoryEvent {
    history::HistoryEvent {
        event_id: event.event_id,
        event_time: Some(to_proto_timestamp(event.happened_at)),
        event_type: event_type_for_kind(&event.kind),
        attributes: Some(attributes_for_kind(event)),
        user_metadata: event_user_metadata(event),
        event_group_markers: event
            .event_group_markers
            .iter()
            .map(marker_to_proto)
            .collect(),
        links: event_links(event),
        worker_may_ignore: event_worker_may_ignore(event),
        task_id: event_task_id(event),
        principal: principal.map(|principal| proto_common::Principal {
            r#type: principal.principal_type.clone(),
            name: principal.name.clone(),
        }),
        ..Default::default()
    }
}

/// A strictly increasing, globally-monotonic sortable id for an event.
///
/// Temporal assigns each event a shard-global `TaskId` from the persistence
/// task-id generator; tokeira has no such counter, so it synthesizes one from
/// the event's durable wall-clock time plus its in-run event id. `event_id`
/// strictly increases within a run (breaking ties when several events share a
/// `happened_at`), and `happened_at` advances across continue-as-new
/// generations — the CaN min-backoff guarantees a ~1s gap, far larger than any
/// per-run event count — so the id is monotonic across the whole run chain, not
/// just within one run (`TestWorkflowContinueAsNewTaskID` asserts strictly
/// increasing task ids WITHOUT resetting the floor between runs).
fn event_task_id(event: &HistoryEvent) -> i64 {
    (event.happened_at.unix_timestamp_nanos() as i64).saturating_add(event.event_id)
}

/// Whether the worker may skip this event during replay without failing.
///
/// The SDK's `ProcessEvent` switch fails with `ErrUnknownHistoryEvent` for any
/// event type it does not explicitly handle *unless* `worker_may_ignore` is set
/// (`internal_event_handlers.go` default arm @ sdk v1.41.1). `WorkflowExecutionOptionsUpdated`
/// is such an event: the SDK has no handler for it, and it can land in worker-
/// delivered history (e.g. a UseExisting Nexus-caller attach records an
/// OPTIONS_UPDATED event against the running handler workflow). v1.31.0 marks the
/// event ignorable at creation time so replay tolerates it; we mirror that exactly
/// (`event.WorkerMayIgnore = true` in `CreateWorkflowExecutionOptionsUpdatedEvent`,
/// service/history/historybuilder/event_factory.go @ v1.31.0).
fn event_worker_may_ignore(event: &HistoryEvent) -> bool {
    matches!(
        event.kind,
        HistoryEventKind::WorkflowExecutionOptionsUpdated { .. }
            | HistoryEventKind::WorkflowUpdateCallbacksAttached { .. }
            | HistoryEventKind::NexusOperationCancelRequestCompleted { .. }
            | HistoryEventKind::NexusOperationCancelRequestFailed { .. }
    )
}

fn opt_run_id(r: &Option<tokeira_types::RunId>) -> String {
    r.as_ref().map(|id| id.0.to_string()).unwrap_or_default()
}

fn opt_string(s: &Option<String>) -> String {
    s.clone().unwrap_or_default()
}

fn marker_to_proto(value: &EventGroupMarker) -> proto_sdk::EventGroupMarker {
    let variant = match value {
        EventGroupMarker::Unset => None,
        EventGroupMarker::Label { id, label } => Some(marker::Variant::Label(marker::Label {
            id: id.clone(),
            label: label.as_ref().map(payload_from_domain),
        })),
        EventGroupMarker::InboundEvent { inbound_event_id } => {
            Some(marker::Variant::InboundEvent(marker::InboundEvent {
                inbound_event_id: *inbound_event_id,
            }))
        }
        EventGroupMarker::InboundUpdate { inbound_update_id } => {
            Some(marker::Variant::InboundUpdate(marker::InboundUpdate {
                inbound_update_id: inbound_update_id.clone(),
            }))
        }
    };
    proto_sdk::EventGroupMarker { variant }
}

fn event_user_metadata(event: &HistoryEvent) -> Option<proto_sdk::UserMetadata> {
    if let Some(metadata) = &event.user_metadata {
        return Some(user_metadata_to_proto(metadata));
    }
    match &event.kind {
        HistoryEventKind::WorkflowExecutionStarted { user_metadata, .. }
        | HistoryEventKind::WorkflowExecutionStartedV2 { user_metadata, .. }
        | HistoryEventKind::WorkflowExecutionStartedV3 { user_metadata, .. } => {
            user_metadata.as_ref().map(user_metadata_to_proto)
        }
        _ => None,
    }
}

fn event_links(event: &HistoryEvent) -> Vec<proto_common::Link> {
    match &event.kind {
        HistoryEventKind::WorkflowExecutionStarted { links, .. }
        | HistoryEventKind::WorkflowExecutionStartedV2 { links, .. }
        | HistoryEventKind::WorkflowExecutionStartedV3 { links, .. } => {
            links.iter().map(link_to_proto).collect()
        }
        HistoryEventKind::WorkflowExecutionSignaled { links, .. } => {
            // Signal links are top-level history metadata, not signaled-event
            // attributes. This mirrors Temporal's event factory and the
            // vendored `HistoryEvent.links = 302` field
            // (`service/history/historybuilder/event_factory.go @ v1.31.0`).
            links.iter().map(link_to_proto).collect()
        }
        HistoryEventKind::WorkflowExecutionCancelRequested { links, .. }
        | HistoryEventKind::WorkflowExecutionTerminated { links, .. } => {
            // Lifecycle-request links are outer-event metadata in v1.31.0
            // (`service/history/historybuilder/event_factory.go:578-590` and
            // `service/history/workflow/util.go:105-145 @ v1.31.0`).
            links.iter().map(link_to_proto).collect()
        }
        // Nexus start/completion links are handler-returned and recorded on the
        // event, not the attributes (`saveResult` sets `e.Links = links` @ v1.31.0).
        HistoryEventKind::NexusOperationStarted { links, .. }
        | HistoryEventKind::NexusOperationCompleted { links, .. } => {
            links.iter().map(link_to_proto).collect()
        }
        // OnConflictOptions attach records the attached links on the event, not
        // the attributes (`event.Links = links` in
        // CreateWorkflowExecutionOptionsUpdatedEvent, event_factory.go:419 @ v1.31.0).
        HistoryEventKind::WorkflowExecutionOptionsUpdated { attached_links, .. } => {
            attached_links.iter().map(link_to_proto).collect()
        }
        // The accepted event carries the links of its request's Nexus
        // callbacks (`AddWorkflowExecutionUpdateAcceptedEvent`,
        // `service/history/workflow/mutable_state_impl.go:5652-5673
        // @ v1.32.0`).
        HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
            accepted_request: Some(request),
            ..
        } => decode_each::<proto_common::Callback>(
            &request.update_id,
            "completion_callbacks",
            &request.completion_callbacks,
        )
        .into_iter()
        .filter(|callback| {
            matches!(
                callback.variant,
                Some(proto_common::callback::Variant::Nexus(_))
            )
        })
        .flat_map(|callback| callback.links)
        .collect(),
        _ => Vec::new(),
    }
}

fn user_metadata_to_proto(metadata: &UserMetadata) -> proto_sdk::UserMetadata {
    proto_sdk::UserMetadata {
        summary: metadata.summary.as_ref().map(payload_from_domain),
        details: metadata.details.as_ref().map(payload_from_domain),
    }
}

fn link_to_proto(link: &Link) -> proto_common::Link {
    use proto_common::link::Variant;
    match link {
        Link::WorkflowEvent {
            namespace,
            workflow_id,
            run_id,
            reference,
        } => proto_common::Link {
            variant: Some(Variant::WorkflowEvent(proto_common::link::WorkflowEvent {
                namespace: namespace.clone(),
                workflow_id: workflow_id.clone(),
                run_id: run_id.clone(),
                reference: reference.as_ref().map(link_reference_to_proto),
            })),
        },
        Link::BatchJob { job_id } => proto_common::Link {
            variant: Some(Variant::BatchJob(proto_common::link::BatchJob {
                job_id: job_id.clone(),
            })),
        },
        Link::Activity {
            namespace,
            activity_id,
            run_id,
        } => proto_common::Link {
            variant: Some(Variant::Activity(proto_common::link::Activity {
                namespace: namespace.clone(),
                activity_id: activity_id.clone(),
                run_id: run_id.clone(),
            })),
        },
        Link::NexusOperation {
            namespace,
            operation_id,
            run_id,
        } => proto_common::Link {
            variant: Some(Variant::NexusOperation(
                proto_common::link::NexusOperation {
                    namespace: namespace.clone(),
                    operation_id: operation_id.clone(),
                    run_id: run_id.clone(),
                },
            )),
        },
    }
}

fn link_reference_to_proto(
    reference: &LinkWorkflowEventReference,
) -> proto_common::link::workflow_event::Reference {
    use proto_common::link::workflow_event::{EventReference, Reference, RequestIdReference};
    match reference {
        LinkWorkflowEventReference::Event {
            event_id,
            event_type,
        } => Reference::EventRef(EventReference {
            event_id: *event_id,
            event_type: *event_type,
        }),
        LinkWorkflowEventReference::RequestId {
            request_id,
            event_type,
        } => Reference::RequestIdRef(RequestIdReference {
            request_id: request_id.clone(),
            event_type: *event_type,
        }),
    }
}

fn completion_callback_to_proto(callback: &CompletionCallback) -> proto_common::Callback {
    let variant = match &callback.spec {
        CallbackSpec::Nexus { url, header } => Some(proto_common::callback::Variant::Nexus(
            proto_common::callback::Nexus {
                url: url.clone(),
                header: header.clone(),
            },
        )),
    };
    proto_common::Callback {
        variant,
        links: callback.links.iter().map(link_to_proto).collect(),
    }
}

fn priority_to_proto(priority: &Priority) -> proto_common::Priority {
    proto_common::Priority {
        priority_key: priority.priority_key,
        fairness_key: priority.fairness_key.clone(),
        fairness_weight: priority.fairness_weight,
    }
}

fn marker_detail(value: &str) -> tokeira_types::Payloads {
    tokeira_types::Payloads(vec![tokeira_types::Payload::new(value.as_bytes().to_vec())])
}

fn pause_marker(marker_name: &str, identity: &str, reason: &str, request_id: &str) -> Attributes {
    Attributes::MarkerRecordedEventAttributes(history::MarkerRecordedEventAttributes {
        marker_name: marker_name.to_string(),
        details: [
            ("identity".to_string(), marker_detail(identity)),
            ("reason".to_string(), marker_detail(reason)),
            ("request_id".to_string(), marker_detail(request_id)),
        ]
        .into_iter()
        .map(|(key, value)| (key, payloads_from_domain(&value)))
        .collect(),
        ..Default::default()
    })
}

/// The accepted event's attributes. The server's outgoing message id for the
/// update's request is `"{update_id}/request"` (`outgoingMessageID`,
/// `service/history/workflow/update/update.go`), which
/// `CreateWorkflowExecutionUpdateAcceptedEvent` records with the request
/// (`service/history/historybuilder/event_factory.go:432-448 @ v1.32.0`).
fn update_accepted_attributes(
    update_id: &str,
    accepted_request_sequencing_event_id: i64,
    accepted_request: Option<proto_update::Request>,
) -> Attributes {
    Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(
        history::WorkflowExecutionUpdateAcceptedEventAttributes {
            protocol_instance_id: update_id.to_string(),
            accepted_request_message_id: format!("{update_id}/request"),
            accepted_request_sequencing_event_id,
            accepted_request,
        },
    )
}

/// The completed event's attributes: `meta`, `outcome` and
/// `accepted_event_id`
/// (`service/history/historybuilder/event_factory.go:450-463 @ v1.32.0`).
fn update_completed_attributes(
    update_id: &str,
    identity: &str,
    accepted_event_id: i64,
    outcome: &tokeira_kernel::UpdateEventOutcome,
) -> Attributes {
    let value = match outcome {
        tokeira_kernel::UpdateEventOutcome::Success(result) => Some(
            proto_update::outcome::Value::Success(payloads_from_domain(result)),
        ),
        tokeira_kernel::UpdateEventOutcome::Failure(failure) => Some(
            proto_update::outcome::Value::Failure(payload_to_failure(failure)),
        ),
        tokeira_kernel::UpdateEventOutcome::Empty => None,
    };
    Attributes::WorkflowExecutionUpdateCompletedEventAttributes(
        history::WorkflowExecutionUpdateCompletedEventAttributes {
            meta: Some(proto_update::Meta {
                update_id: update_id.to_string(),
                identity: identity.to_string(),
            }),
            outcome: Some(proto_update::Outcome { value }),
            accepted_event_id,
        },
    )
}

fn event_type_for_kind(kind: &HistoryEventKind) -> i32 {
    use tokeira_proto::enums::EventType as E;
    let et = match kind {
        HistoryEventKind::WorkflowExecutionStarted { .. }
        | HistoryEventKind::WorkflowExecutionStartedV2 { .. }
        | HistoryEventKind::WorkflowExecutionStartedV3 { .. } => E::WorkflowExecutionStarted,
        HistoryEventKind::WorkflowExecutionCompleted { .. } => E::WorkflowExecutionCompleted,
        HistoryEventKind::WorkflowExecutionFailed { .. } => E::WorkflowExecutionFailed,
        HistoryEventKind::WorkflowExecutionTimedOut { .. } => E::WorkflowExecutionTimedOut,
        HistoryEventKind::WorkflowExecutionCancelRequested { .. } => {
            E::WorkflowExecutionCancelRequested
        }
        HistoryEventKind::WorkflowExecutionCanceled { .. } => E::WorkflowExecutionCanceled,
        HistoryEventKind::WorkflowExecutionTerminated { .. } => E::WorkflowExecutionTerminated,
        HistoryEventKind::WorkflowExecutionContinuedAsNew { .. } => {
            E::WorkflowExecutionContinuedAsNew
        }
        HistoryEventKind::WorkflowExecutionSignaled { .. } => E::WorkflowExecutionSignaled,
        HistoryEventKind::WorkflowExecutionPaused { .. }
        | HistoryEventKind::WorkflowExecutionUnpaused { .. } => E::MarkerRecorded,
        HistoryEventKind::WorkflowTaskScheduled { .. } => E::WorkflowTaskScheduled,
        HistoryEventKind::WorkflowTaskStarted { .. } => E::WorkflowTaskStarted,
        HistoryEventKind::WorkflowTaskCompleted { .. } => E::WorkflowTaskCompleted,
        HistoryEventKind::WorkflowTaskFailed { .. } => E::WorkflowTaskFailed,
        HistoryEventKind::WorkflowTaskTimedOut { .. } => E::WorkflowTaskTimedOut,
        HistoryEventKind::ActivityTaskScheduled { .. } => E::ActivityTaskScheduled,
        HistoryEventKind::ActivityTaskStarted { .. }
        | HistoryEventKind::ActivityTaskStartedWithVersion { .. } => E::ActivityTaskStarted,
        HistoryEventKind::ActivityTaskCompleted { .. } => E::ActivityTaskCompleted,
        HistoryEventKind::ActivityTaskFailed { .. } => E::ActivityTaskFailed,
        HistoryEventKind::ActivityTaskTimedOut { .. } => E::ActivityTaskTimedOut,
        HistoryEventKind::ActivityTaskCanceled { .. } => E::ActivityTaskCanceled,
        HistoryEventKind::ActivityTaskCancelRequested { .. } => E::ActivityTaskCancelRequested,
        HistoryEventKind::TimerStarted { .. } => E::TimerStarted,
        HistoryEventKind::TimerFired { .. } => E::TimerFired,
        HistoryEventKind::TimerCanceled { .. } => E::TimerCanceled,
        HistoryEventKind::MarkerRecorded { .. } => E::MarkerRecorded,
        HistoryEventKind::StartChildWorkflowExecutionInitiated { .. }
        | HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 { .. } => {
            E::StartChildWorkflowExecutionInitiated
        }
        HistoryEventKind::ChildWorkflowExecutionStarted { .. } => E::ChildWorkflowExecutionStarted,
        HistoryEventKind::StartChildWorkflowExecutionFailed { .. } => {
            E::StartChildWorkflowExecutionFailed
        }
        HistoryEventKind::ChildWorkflowExecutionCompleted { .. } => {
            E::ChildWorkflowExecutionCompleted
        }
        HistoryEventKind::ChildWorkflowExecutionFailed { .. } => E::ChildWorkflowExecutionFailed,
        HistoryEventKind::ChildWorkflowExecutionCanceled { .. } => {
            E::ChildWorkflowExecutionCanceled
        }
        HistoryEventKind::ChildWorkflowExecutionTerminated { .. }
        | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 { .. } => {
            E::ChildWorkflowExecutionTerminated
        }
        HistoryEventKind::ChildWorkflowExecutionTimedOut { .. }
        | HistoryEventKind::ChildWorkflowExecutionTimedOutV2 { .. } => {
            E::ChildWorkflowExecutionTimedOut
        }
        HistoryEventKind::SignalExternalWorkflowExecutionInitiated { .. }
        | HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly { .. } => {
            E::SignalExternalWorkflowExecutionInitiated
        }
        HistoryEventKind::ExternalWorkflowExecutionSignaled { .. }
        | HistoryEventKind::ExternalWorkflowExecutionSignaledV2 { .. } => {
            E::ExternalWorkflowExecutionSignaled
        }
        HistoryEventKind::SignalExternalWorkflowExecutionFailed { .. }
        | HistoryEventKind::SignalExternalWorkflowExecutionFailedV2 { .. } => {
            E::SignalExternalWorkflowExecutionFailed
        }
        HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedChildOnly { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason { .. } => {
            E::RequestCancelExternalWorkflowExecutionInitiated
        }
        HistoryEventKind::ExternalWorkflowExecutionCancelRequested { .. } => {
            E::ExternalWorkflowExecutionCancelRequested
        }
        HistoryEventKind::RequestCancelExternalWorkflowExecutionFailed { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionFailedV2 { .. } => {
            E::RequestCancelExternalWorkflowExecutionFailed
        }
        HistoryEventKind::NexusOperationScheduled { .. } => E::NexusOperationScheduled,
        HistoryEventKind::NexusOperationStarted { .. } => E::NexusOperationStarted,
        HistoryEventKind::NexusOperationCompleted { .. } => E::NexusOperationCompleted,
        HistoryEventKind::NexusOperationFailed { .. } => E::NexusOperationFailed,
        HistoryEventKind::NexusOperationCanceled { .. }
        | HistoryEventKind::NexusOperationCanceledWithFailure { .. } => E::NexusOperationCanceled,
        HistoryEventKind::NexusOperationTimedOut { .. } => E::NexusOperationTimedOut,
        HistoryEventKind::NexusOperationCancelRequested { .. } => E::NexusOperationCancelRequested,
        HistoryEventKind::NexusOperationCancelRequestCompleted { .. } => {
            E::NexusOperationCancelRequestCompleted
        }
        HistoryEventKind::NexusOperationCancelRequestFailed { .. } => {
            E::NexusOperationCancelRequestFailed
        }
        HistoryEventKind::WorkflowExecutionUpdateAccepted { .. }
        | HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 { .. } => {
            E::WorkflowExecutionUpdateAccepted
        }
        HistoryEventKind::WorkflowExecutionUpdateAdmitted { .. }
        | HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 { .. } => {
            E::WorkflowExecutionUpdateAdmitted
        }
        HistoryEventKind::WorkflowPropertiesModified { .. } => E::WorkflowPropertiesModified,
        HistoryEventKind::UpsertWorkflowSearchAttributes { .. } => {
            E::UpsertWorkflowSearchAttributes
        }
        HistoryEventKind::WorkflowExecutionUpdateCompleted { .. }
        | HistoryEventKind::WorkflowExecutionUpdateCompletedV2 { .. }
        | HistoryEventKind::WorkflowExecutionUpdateCompletedV3 { .. } => {
            E::WorkflowExecutionUpdateCompleted
        }
        HistoryEventKind::WorkflowExecutionUpdateRejected { .. } => {
            E::WorkflowExecutionUpdateRejected
        }
        HistoryEventKind::WorkflowExecutionOptionsUpdated { .. }
        | HistoryEventKind::WorkflowUpdateCallbacksAttached { .. } => {
            E::WorkflowExecutionOptionsUpdated
        }
    };
    et as i32
}

use history::history_event::Attributes;
use tokeira_kernel::{
    command::{
        ContinueAsNewInitiator, RetryState, WorkflowTaskFailedCause, WorkflowTaskTimeoutType,
    },
    state::{
        CallbackSpec, CompletionCallback, Link, LinkWorkflowEventReference, ParentClosePolicy,
        Priority, UserMetadata,
    },
};
use tokeira_proto::public::temporal::api::{
    common::v1 as proto_common, failure::v1 as proto_failure, sdk::v1 as proto_sdk,
};

#[allow(clippy::too_many_lines)]
// v1.62-sync: writes deprecated history event fields for wire-compat with
// v0.4-era SDK history readers. Four deprecations land here:
// - `WorkflowExecutionContinuedAsNewEventAttributes.failure` — v1.62 moves
//   failure to the wrapper event level; v0.4 readers still expect the inner.
// - `SignalExternalWorkflowExecutionInitiatedEventAttributes.control` and
//   `RequestCancelExternalWorkflowExecutionInitiatedEventAttributes.control`
//   — v1.62 replaces `control` with an `input_payload`-based shape; v0.4
//   readers still consume `control`.
// - `NexusOperationStartedEventAttributes.operation_id` — v1.62 renames to
//   `operation_token`; v0.4 readers still expect `operation_id`.
// Serialised history is part of the SDK-visible contract and cannot be
// quietly migrated without a replay-compat spec.
#[allow(deprecated)]
fn attributes_for_kind(event: &HistoryEvent) -> Attributes {
    let stamp = |stamp: &tokeira_kernel::WorkerVersionStamp| proto_common::WorkerVersionStamp {
        build_id: stamp.build_id.clone(),
        use_versioning: stamp.use_versioning,
    };
    match &event.kind {
        HistoryEventKind::WorkflowExecutionStarted {
            workflow_type,
            task_queue,
            input,
            header,
            workflow_start_delay,
            completion_callbacks,
            user_metadata: _,
            links: _,
            memo,
            search_attributes,
            request_id: _,
            identity,
            continued_execution_run_id,
            first_execution_run_id,
            retry_policy,
            initiator,
            attempt,
            workflow_execution_timeout,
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
            versioning_info,
            worker_deployment_name: _,
            priority,
            ..
        }
        | HistoryEventKind::WorkflowExecutionStartedV2 {
            workflow_type,
            task_queue,
            input,
            header,
            workflow_start_delay,
            completion_callbacks,
            user_metadata: _,
            links: _,
            memo,
            search_attributes,
            request_id: _,
            identity,
            continued_execution_run_id,
            first_execution_run_id,
            retry_policy,
            initiator,
            attempt,
            workflow_execution_timeout,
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
            versioning_info,
            worker_deployment_name: _,
            priority,
            ..
        }
        | HistoryEventKind::WorkflowExecutionStartedV3 {
            workflow_type,
            task_queue,
            input,
            header,
            workflow_start_delay,
            completion_callbacks,
            user_metadata: _,
            links: _,
            memo,
            search_attributes,
            request_id: _,
            identity,
            continued_execution_run_id,
            first_execution_run_id,
            retry_policy,
            initiator,
            attempt,
            workflow_execution_timeout,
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
            versioning_info,
            worker_deployment_name: _,
            priority,
            ..
        } => Attributes::WorkflowExecutionStartedEventAttributes(
            history::WorkflowExecutionStartedEventAttributes {
                // Reset refreshes live timeouts without rewriting the start
                // (service/history/ndc/workflow_resetter.go:316-324,683-695 @ v1.32.0).
                workflow_execution_expiration_time: event.kind.recorded_execution_expiration().map(to_proto_timestamp),
                inherited_build_id: event.kind.inherited_build_id().map_or_else(String::new, |id| id.0.clone()),
                source_version_stamp: event.kind.source_version_stamp().map(stamp),
                workflow_type: Some(proto_common::WorkflowType {
                    name: workflow_type.0.clone(),
                }),
                parent_workflow_namespace: parent_namespace_name.clone().unwrap_or_default(),
                parent_workflow_namespace_id: parent_namespace_id
                    .map(|id| id.0.to_string())
                    .unwrap_or_default(),
                parent_workflow_execution: parent_workflow_id.as_ref().map(|workflow_id| {
                    proto_common::WorkflowExecution {
                        workflow_id: workflow_id.0.clone(),
                        run_id: opt_run_id(parent_run_id),
                    }
                }),
                root_workflow_execution: root_workflow_id.as_ref().map(|workflow_id| {
                    proto_common::WorkflowExecution {
                        workflow_id: workflow_id.0.clone(),
                        run_id: opt_run_id(root_run_id),
                    }
                }),
                parent_initiated_event_id: *parent_initiated_event_id,
                task_queue: Some(task_queue_from_domain(task_queue)),
                input: Some(payloads_from_domain(input)),
                memo: tokeira_proto::conversions::common::filtered_memo_from_domain(memo),
                search_attributes: tokeira_proto::conversions::common::filtered_search_attributes_from_domain(search_attributes),
                continued_execution_run_id: opt_run_id(continued_execution_run_id),
                continued_failure: continued_failure.as_ref().map(payload_to_failure),
                last_completion_result: last_completion_result.as_ref().map(payloads_from_domain),
                original_execution_run_id: opt_run_id(original_execution_run_id),
                first_execution_run_id: opt_run_id(first_execution_run_id),
                cron_schedule: cron_schedule.clone().unwrap_or_default(),
                retry_policy: retry_policy.as_ref().map(retry_policy_to_proto),
                // None (fresh client start) → CONTINUE_AS_NEW_INITIATOR_UNSPECIFIED (0).
                initiator: initiator
                    .as_ref()
                    .map(continue_as_new_initiator_i32)
                    .unwrap_or_default(),
                attempt: *attempt as i32,
                workflow_execution_timeout: to_opt_proto_duration(*workflow_execution_timeout),
                // Only a positive execution limit fills an omitted run field
                // (service/history/api/create_workflow_util.go:333-344,368-373 @ v1.32.0).
                workflow_run_timeout: to_opt_proto_duration(
                    event.kind.started_run_timeout().or(workflow_execution_timeout.filter(|d| d.is_positive())),
                ),
                workflow_task_timeout: Some(to_proto_duration(*workflow_task_timeout)),
                identity: identity.clone(),
                header: header.as_ref().map(headers_from_domain),
                first_workflow_task_backoff: to_opt_proto_duration(*workflow_start_delay),
                completion_callbacks: completion_callbacks
                    .iter()
                    .map(completion_callback_to_proto)
                    .collect(),
                priority: priority.as_ref().map(priority_to_proto),
                eager_execution_accepted: event.kind.eager_execution_accepted(),
                versioning_override: versioning_info
                    .as_ref()
                    .and_then(|info| info.versioning_override.as_ref())
                    .map(versioning_override_from_kernel),
                inherited_pinned_version: inherited_pinned_version(versioning_info.as_ref()),
                inherited_auto_upgrade_info: inherited_auto_upgrade_info(
                    versioning_info.as_ref(),
                ),
                declined_target_version_upgrade: versioning_info
                    .as_ref()
                    .and_then(declined_target_version_to_proto),
                ..Default::default()
            },
        ),
        HistoryEventKind::WorkflowExecutionCompleted {
            workflow_task_completed_event_id,
            result,
            new_execution_run_id,
        } => {
            Attributes::WorkflowExecutionCompletedEventAttributes(
                history::WorkflowExecutionCompletedEventAttributes {
                    result: Some(payloads_from_domain(result)),
                    workflow_task_completed_event_id: *workflow_task_completed_event_id,
                    new_execution_run_id: opt_run_id(new_execution_run_id),
                    ..Default::default()
                },
            )
        }
        HistoryEventKind::WorkflowExecutionFailed {
            workflow_task_completed_event_id,
            failure,
            retry_state,
            attempt: _,
            new_execution_run_id,
        } => {
            let failure = Some(payload_to_failure(failure));
            Attributes::WorkflowExecutionFailedEventAttributes(
                history::WorkflowExecutionFailedEventAttributes {
                    failure,
                    retry_state: retry_state_i32(retry_state),
                    workflow_task_completed_event_id: *workflow_task_completed_event_id,
                    new_execution_run_id: opt_run_id(new_execution_run_id),
                },
            )
        }
        HistoryEventKind::WorkflowExecutionTimedOut {
            timeout_type: _,
            retry_state,
            new_execution_run_id,
        } => Attributes::WorkflowExecutionTimedOutEventAttributes(
            history::WorkflowExecutionTimedOutEventAttributes {
                retry_state: retry_state_i32(retry_state),
                new_execution_run_id: opt_run_id(new_execution_run_id),
                ..Default::default()
            },
        ),
        HistoryEventKind::WorkflowExecutionCancelRequested {
            reason,
            external_workflow_execution,
            external_initiated_event_id,
            identity,
            request_id: _,
            links: _,
        } => {
            let ext_exec =
                external_workflow_execution
                    .as_ref()
                    .map(|e| proto_common::WorkflowExecution {
                        workflow_id: e.workflow_id.0.clone(),
                        run_id: e.run_id.0.to_string(),
                    });
            Attributes::WorkflowExecutionCancelRequestedEventAttributes(
                history::WorkflowExecutionCancelRequestedEventAttributes {
                    cause: reason.clone(),
                    external_initiated_event_id: *external_initiated_event_id,
                    external_workflow_execution: ext_exec,
                    identity: identity.clone(),
                    ..Default::default()
                },
            )
        }
        HistoryEventKind::WorkflowExecutionCanceled {
            workflow_task_completed_event_id,
            details,
        } => {
            Attributes::WorkflowExecutionCanceledEventAttributes(
                history::WorkflowExecutionCanceledEventAttributes {
                    workflow_task_completed_event_id: *workflow_task_completed_event_id,
                    details: details.as_ref().map(payloads_from_domain),
                },
            )
        }
        HistoryEventKind::WorkflowExecutionTerminated {
            reason,
            details,
            identity,
            links: _,
        } => Attributes::WorkflowExecutionTerminatedEventAttributes(
            history::WorkflowExecutionTerminatedEventAttributes {
                reason: reason.clone(),
                details: details.as_ref().map(payloads_from_domain),
                identity: identity.clone(),
            },
        ),
        HistoryEventKind::WorkflowExecutionContinuedAsNew {
            inherit_build_id,
            new_run_id,
            workflow_type,
            task_queue,
            input,
            memo,
            search_attributes,
            workflow_execution_timeout: _,
            workflow_run_timeout,
            workflow_task_timeout,
            retry_policy: _,
            initiator,
            failure,
            last_completion_result,
            backoff_start_interval,
            cron_schedule: _,
            // The CaN event proto has no header field — it is authored on the
            // successor run's WorkflowExecutionStarted instead.
            header: _,
            initial_versioning_behavior,
            successor_versioning_info: _,
            workflow_task_completed_event_id,
        } => Attributes::WorkflowExecutionContinuedAsNewEventAttributes(
            history::WorkflowExecutionContinuedAsNewEventAttributes {
                inherit_build_id: *inherit_build_id,
                new_execution_run_id: new_run_id.0.to_string(),
                workflow_type: Some(proto_common::WorkflowType {
                    name: workflow_type.0.clone(),
                }),
                task_queue: Some(task_queue_from_domain(task_queue)),
                input: Some(payloads_from_domain(input)),
                memo: tokeira_proto::conversions::common::filtered_memo_from_domain(memo),
                search_attributes: tokeira_proto::conversions::common::filtered_search_attributes_from_domain(search_attributes),
                // The validated command always supplies a duration, including zero
                // (service/history/api/command_attr_validator.go:435-445 and
                // service/history/historybuilder/event_factory.go:489-490 @ v1.32.0).
                workflow_run_timeout: Some(to_proto_duration(workflow_run_timeout.unwrap_or_default())),
                workflow_task_timeout: Some(to_proto_duration(*workflow_task_timeout)),
                initiator: continue_as_new_initiator_i32(initiator),
                failure: failure.as_ref().map(payload_to_failure),
                last_completion_result: last_completion_result.as_ref().map(payloads_from_domain),
                backoff_start_interval: to_opt_proto_duration(*backoff_start_interval),
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                initial_versioning_behavior: continue_as_new_versioning_behavior_i32(
                    *initial_versioning_behavior,
                ),
                ..Default::default()
            },
        ),
        HistoryEventKind::WorkflowExecutionSignaled {
            signal_name,
            input,
            header,
            links: _,
            request_id: _,
            identity,
        } => Attributes::WorkflowExecutionSignaledEventAttributes(
            history::WorkflowExecutionSignaledEventAttributes {
                signal_name: signal_name.clone(),
                input: Some(payloads_from_domain(input)),
                identity: opt_string(identity),
                header: header.as_ref().map(headers_from_domain),
                ..Default::default()
            },
        ),
        HistoryEventKind::WorkflowExecutionPaused {
            identity,
            reason,
            request_id,
        } => pause_marker("tokeira:paused", identity, reason, request_id),
        HistoryEventKind::WorkflowExecutionUnpaused {
            identity,
            reason,
            request_id,
        } => pause_marker("tokeira:unpaused", identity, reason, request_id),
        HistoryEventKind::WorkflowTaskScheduled {
            logical_seq: _,
            task_queue,
            workflow_task_timeout,
            attempt,
        } => Attributes::WorkflowTaskScheduledEventAttributes(
            history::WorkflowTaskScheduledEventAttributes {
                task_queue: Some({
                    // v1.31.0's `CurrentTaskQueue()` stamps `Kind: NORMAL` on the
                    // scheduled event's task queue (mutable_state_impl.go:1314-1327
                    // @ v1.31.0). The corpus asserts it on the speculative task
                    // materialized by a normal-queue schedule-to-start timeout
                    // (`ScheduleToStartTimeoutOnNormalTaskQueue`, event 5 Kind=1).
                    let mut tq = task_queue_from_domain(task_queue);
                    tq.kind = tokeira_proto::enums::TaskQueueKind::Normal as i32;
                    tq
                }),
                start_to_close_timeout: Some(to_proto_duration(*workflow_task_timeout)),
                attempt: *attempt as i32,
            },
        ),
        HistoryEventKind::WorkflowTaskStarted {
            worker_version,
            build_id_redirect_counter,
            logical_seq: _,
            scheduled_event_id,
            attempt: _,
            identity,
            request_id,
            history_size_bytes,
            suggest_continue_as_new,
            suggest_continue_as_new_reasons,
            target_worker_deployment_version_changed,
            target_version_changed_enabled: _,
            target_revision_number: _,
            target_deployment_version: _,
        } => Attributes::WorkflowTaskStartedEventAttributes(
            history::WorkflowTaskStartedEventAttributes {
                worker_version: worker_version.as_ref().map(stamp),
                build_id_redirect_counter: *build_id_redirect_counter,
                scheduled_event_id: *scheduled_event_id,
                identity: identity.0.clone(),
                request_id: request_id.clone(),
                history_size_bytes: *history_size_bytes,
                suggest_continue_as_new: *suggest_continue_as_new,
                // Field 8 (`history/v1/message.proto:297-327`); the kernel keeps
                // the list in enum order and empty iff the flag is false.
                suggest_continue_as_new_reasons: suggest_continue_as_new_reasons
                    .iter()
                    .map(|reason| suggest_continue_as_new_reason_to_proto(*reason) as i32)
                    .collect(),
                target_worker_deployment_version_changed:
                    *target_worker_deployment_version_changed,
            },
        ),
        HistoryEventKind::WorkflowTaskCompleted {
            logical_seq: _,
            scheduled_event_id,
            started_event_id,
            identity,
            sdk_metadata,
            metering_metadata,
            worker_version,
            versioning_behavior,
            deployment_version,
            worker_deployment_name,
        } => Attributes::WorkflowTaskCompletedEventAttributes(
            history::WorkflowTaskCompletedEventAttributes {
                scheduled_event_id: *scheduled_event_id,
                started_event_id: *started_event_id,
                identity: identity.0.clone(),
                sdk_metadata: sdk_metadata.as_ref().and_then(|bytes| {
                    tokeira_proto::public::temporal::api::sdk::v1::WorkflowTaskCompletedMetadata::decode(bytes.as_slice()).ok()
                }),
                metering_metadata: metering_metadata
                    .as_ref()
                    .and_then(|bytes| proto_common::MeteringMetadata::decode(bytes.as_slice()).ok()),
                binary_checksum: worker_version
                    .as_ref()
                    .map(|version| version.binary_checksum.clone())
                    .unwrap_or_default(),
                worker_version: worker_version.as_ref().and_then(|version| {
                    version.stamp.as_ref().map(stamp)
                }),
                versioning_behavior: versioning_behavior_to_proto(*versioning_behavior),
                deployment_version: deployment_version.as_ref().map(deployment_version_to_proto),
                worker_deployment_name: worker_deployment_name.clone().unwrap_or_default(),
                ..Default::default()
            },
        ),
        HistoryEventKind::WorkflowTaskFailed {
            logical_seq: _,
            scheduled_event_id,
            started_event_id,
            failure_cause,
            failure_details,
            identity,
            base_run_id,
            new_run_id,
            fork_event_version,
            fork_event_id: _,
        } => {
            let failure = failure_details.as_ref().map(payload_to_failure);
            Attributes::WorkflowTaskFailedEventAttributes(
                history::WorkflowTaskFailedEventAttributes {
                    scheduled_event_id: *scheduled_event_id,
                    started_event_id: *started_event_id,
                    cause: wft_failed_cause_i32(failure_cause),
                    failure,
                    identity: identity.0.clone(),
                    base_run_id: opt_run_id(base_run_id),
                    new_run_id: opt_run_id(new_run_id),
                    fork_event_version: fork_event_version.unwrap_or(0),
                    ..Default::default()
                },
            )
        }
        HistoryEventKind::WorkflowTaskTimedOut {
            logical_seq: _,
            scheduled_event_id,
            started_event_id,
            timeout_type,
        } => Attributes::WorkflowTaskTimedOutEventAttributes(
            history::WorkflowTaskTimedOutEventAttributes {
                scheduled_event_id: *scheduled_event_id,
                started_event_id: *started_event_id,
                timeout_type: wft_timeout_i32(timeout_type),
            },
        ),
        HistoryEventKind::ActivityTaskScheduled {
            use_workflow_build_id,
            workflow_task_completed_event_id,
            activity_id,
            activity_type,
            task_queue,
            input,
            schedule_to_close_timeout,
            schedule_to_start_timeout,
            start_to_close_timeout,
            heartbeat_timeout,
            header,
            retry_policy,
            priority,
        } => Attributes::ActivityTaskScheduledEventAttributes(
            history::ActivityTaskScheduledEventAttributes {
                activity_id: activity_id.clone(),
                activity_type: Some(proto_common::ActivityType {
                    name: activity_type.clone(),
                }),
                task_queue: Some(task_queue_from_domain(task_queue)),
                header: header.as_ref().map(headers_from_domain),
                input: Some(payloads_from_domain(input)),
                schedule_to_close_timeout: to_opt_proto_duration(*schedule_to_close_timeout),
                schedule_to_start_timeout: to_opt_proto_duration(*schedule_to_start_timeout),
                start_to_close_timeout: to_opt_proto_duration(*start_to_close_timeout),
                heartbeat_timeout: to_opt_proto_duration(*heartbeat_timeout),
                retry_policy: retry_policy.as_ref().map(retry_policy_to_proto),
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                priority: priority.as_ref().map(priority_to_proto),
                use_workflow_build_id: *use_workflow_build_id,
            },
        ),
        HistoryEventKind::ActivityTaskStartedWithVersion {
            scheduled_event_id,
            attempt,
            identity,
            request_id,
            last_failure,
            ..
        }
        | HistoryEventKind::ActivityTaskStarted {
            scheduled_event_id,
            attempt,
            identity,
            request_id,
            last_failure,
            ..
        } => {
            let (worker_version, build_id_redirect_counter) = match &event.kind {
                HistoryEventKind::ActivityTaskStartedWithVersion {
                    worker_version,
                    build_id_redirect_counter,
                    ..
                } => (Some(stamp(worker_version)), *build_id_redirect_counter),
                _ => (None, 0),
            };
            Attributes::ActivityTaskStartedEventAttributes(
                history::ActivityTaskStartedEventAttributes {
                    worker_version,
                    build_id_redirect_counter,
                    scheduled_event_id: *scheduled_event_id,
                    identity: identity.0.clone(),
                    attempt: *attempt as i32,
                    request_id: request_id.clone(),
                    last_failure: last_failure.as_ref().map(payload_to_failure),
                },
            )
        }
        HistoryEventKind::ActivityTaskCompleted {
            activity_id: _,
            scheduled_event_id,
            started_event_id,
            identity,
            result,
        } => Attributes::ActivityTaskCompletedEventAttributes(
            history::ActivityTaskCompletedEventAttributes {
                result: Some(payloads_from_domain(result)),
                scheduled_event_id: *scheduled_event_id,
                started_event_id: *started_event_id,
                identity: identity
                    .as_ref()
                    .map(|worker| worker.0.clone())
                    .unwrap_or_default(),
                ..Default::default()
            },
        ),
        HistoryEventKind::ActivityTaskFailed {
            activity_id: _,
            scheduled_event_id,
            started_event_id,
            identity,
            retry_state,
            failure,
        } => {
            // A worker may fail an activity without a failure, and the event
            // then has none
            // (service/history/api/respondactivitytaskfailed/api.go:99-116
            // @ v1.31.0).
            let failure = payload_to_optional_failure(failure);
            Attributes::ActivityTaskFailedEventAttributes(
                history::ActivityTaskFailedEventAttributes {
                    failure,
                    scheduled_event_id: *scheduled_event_id,
                    started_event_id: *started_event_id,
                    identity: identity
                        .as_ref()
                        .map(|worker| worker.0.clone())
                        .unwrap_or_default(),
                    retry_state: retry_state_i32(retry_state),
                    ..Default::default()
                },
            )
        }
        HistoryEventKind::ActivityTaskTimedOut {
            activity_id: _,
            scheduled_event_id,
            started_event_id,
            timeout_type,
            retry_state,
            failure,
        } => Attributes::ActivityTaskTimedOutEventAttributes(
            history::ActivityTaskTimedOutEventAttributes {
                // K2: the event carries the runtime-built timeout failure
                // verbatim (message per common/util.go:95, the ScheduleToClose
                // conversion, last_heartbeat_details —
                // timer_queue_active_task_executor.go:301-345 @ v1.31.0). The
                // synthesized placeholder below serves only events written
                // before the field existed.
                failure: Some(failure.as_ref().map(payload_to_failure).unwrap_or_else(|| {
                    proto_failure::Failure {
                        message: format!("activity timed out: {timeout_type}"),
                        failure_info: Some(
                            proto_failure::failure::FailureInfo::TimeoutFailureInfo(
                                proto_failure::TimeoutFailureInfo {
                                    timeout_type: activity_timeout_type_i32(timeout_type),
                                    ..Default::default()
                                },
                            ),
                        ),
                        ..Default::default()
                    }
                })),
                scheduled_event_id: *scheduled_event_id,
                started_event_id: *started_event_id,
                retry_state: retry_state_i32(retry_state),
                ..Default::default()
            },
        ),
        HistoryEventKind::ActivityTaskCanceled {
            activity_id: _,
            scheduled_event_id,
            started_event_id,
            identity,
            details,
        } => Attributes::ActivityTaskCanceledEventAttributes(
            history::ActivityTaskCanceledEventAttributes {
                details: details.as_ref().map(payloads_from_domain),
                scheduled_event_id: *scheduled_event_id,
                started_event_id: *started_event_id,
                identity: identity
                    .as_ref()
                    .map(|worker| worker.0.clone())
                    .unwrap_or_default(),
                ..Default::default()
            },
        ),
        HistoryEventKind::ActivityTaskCancelRequested {
            activity_id,
            scheduled_event_id,
            workflow_task_completed_event_id,
        } => {
            let _ = activity_id;
            Attributes::ActivityTaskCancelRequestedEventAttributes(
                history::ActivityTaskCancelRequestedEventAttributes {
                    scheduled_event_id: *scheduled_event_id,
                    workflow_task_completed_event_id: *workflow_task_completed_event_id,
                },
            )
        }
        HistoryEventKind::TimerStarted {
            workflow_task_completed_event_id,
            timer_id,
            fire_at,
        } => {
            Attributes::TimerStartedEventAttributes(history::TimerStartedEventAttributes {
                timer_id: timer_id.clone(),
                start_to_fire_timeout: Some(to_proto_duration(
                    (*fire_at - event.happened_at).max(time::Duration::ZERO),
                )),
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                ..Default::default()
            })
        }
        HistoryEventKind::TimerFired {
            timer_id,
            started_event_id,
        } => Attributes::TimerFiredEventAttributes(history::TimerFiredEventAttributes {
            timer_id: timer_id.clone(),
            started_event_id: *started_event_id,
        }),
        HistoryEventKind::TimerCanceled {
            workflow_task_completed_event_id,
            timer_id,
            started_event_id,
        } => {
            Attributes::TimerCanceledEventAttributes(history::TimerCanceledEventAttributes {
                timer_id: timer_id.clone(),
                started_event_id: *started_event_id,
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                ..Default::default()
            })
        }
        HistoryEventKind::MarkerRecorded {
            workflow_task_completed_event_id,
            marker_name,
            details,
            failure,
            header,
        } => Attributes::MarkerRecordedEventAttributes(history::MarkerRecordedEventAttributes {
            marker_name: marker_name.clone(),
            details: details
                .iter()
                .map(|(k, v)| (k.clone(), payloads_from_domain(v)))
                .collect(),
            failure: failure.as_ref().map(payload_to_failure),
            header: header.as_ref().map(|h| proto_common::Header {
                fields: h
                    .iter()
                    .map(|(k, v)| (k.clone(), payload_from_domain(v)))
                    .collect(),
            }),
            workflow_task_completed_event_id: *workflow_task_completed_event_id,
            ..Default::default()
        }),
        HistoryEventKind::StartChildWorkflowExecutionInitiated {
            workflow_task_completed_event_id,
            child_workflow_id,
            workflow_type,
            task_queue,
            input,
            namespace_id,
            namespace,
            header,
            memo,
            search_attributes,
            workflow_execution_timeout,
            workflow_run_timeout,
            workflow_task_timeout,
            retry_policy,
            cron_schedule,
            parent_close_policy,
            priority,
        }
        | HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
            workflow_task_completed_event_id,
            child_workflow_id,
            workflow_type,
            task_queue,
            input,
            namespace_id,
            namespace,
            header,
            memo,
            search_attributes,
            workflow_execution_timeout,
            workflow_run_timeout,
            workflow_task_timeout,
            retry_policy,
            cron_schedule,
            parent_close_policy,
            priority,
            ..
        } => Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(
            history::StartChildWorkflowExecutionInitiatedEventAttributes {
                inherit_build_id: event.kind.inherit_build_id(),
                namespace: namespace.clone().unwrap_or_default(),
                workflow_id: child_workflow_id.0.clone(),
                workflow_type: Some(proto_common::WorkflowType {
                    name: workflow_type.0.clone(),
                }),
                task_queue: Some(task_queue_from_domain(task_queue)),
                input: Some(payloads_from_domain(input)),
                namespace_id: namespace_id.0.to_string(),
                header: header.as_ref().map(headers_from_domain),
                memo: tokeira_proto::conversions::common::filtered_memo_from_domain(memo),
                search_attributes: tokeira_proto::conversions::common::filtered_search_attributes_from_domain(search_attributes),
                workflow_execution_timeout: to_opt_proto_duration(*workflow_execution_timeout),
                // A child inherits the execution bound when its run limit is omitted.
                // Validation also materializes zero when both are absent
                // (service/history/api/command_attr_validator.go:551-553 and
                // service/history/historybuilder/event_factory.go:862-864 @ v1.32.0).
                workflow_run_timeout: Some(to_proto_duration(
                    workflow_run_timeout.or(*workflow_execution_timeout).unwrap_or_default(),
                )),
                workflow_task_timeout: Some(to_proto_duration(*workflow_task_timeout)),
                retry_policy: retry_policy.as_ref().map(retry_policy_to_proto),
                cron_schedule: cron_schedule.clone().unwrap_or_default(),
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                parent_close_policy: parent_close_policy_i32(parent_close_policy),
                priority: priority.as_ref().map(priority_to_proto),
                // Even legacy inputs are recorded as the v0.32 oneof
                // (service/history/historybuilder/event_factory.go:876 and
                // common/worker_versioning/worker_versioning.go:1150-1183 @ v1.32.0).
                versioning_override: event.kind.child_versioning_override().map(versioning_override_from_kernel),
                workflow_id_reuse_policy: match event.kind.child_reuse_policy() {
                    Some(tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate) => enums::WorkflowIdReusePolicy::AllowDuplicate as i32,
                    Some(tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicateFailedOnly) => enums::WorkflowIdReusePolicy::AllowDuplicateFailedOnly as i32,
                    Some(tokeira_kernel::WorkflowIdReusePolicy::RejectDuplicate) => enums::WorkflowIdReusePolicy::RejectDuplicate as i32,
                    Some(tokeira_kernel::WorkflowIdReusePolicy::TerminateIfRunning) => enums::WorkflowIdReusePolicy::TerminateIfRunning as i32,
                    None => enums::WorkflowIdReusePolicy::Unspecified as i32,
                },
                ..Default::default()
            },
        ),
        HistoryEventKind::ChildWorkflowExecutionStarted {
            child_workflow_id,
            child_run_id,
            workflow_type,
            initiated_event_id,
            namespace_id,
            namespace,
            header,
        } => Attributes::ChildWorkflowExecutionStartedEventAttributes(
            history::ChildWorkflowExecutionStartedEventAttributes {
                namespace: namespace.clone().unwrap_or_default(),
                namespace_id: namespace_id.map(|id| id.0.to_string()).unwrap_or_default(),
                initiated_event_id: *initiated_event_id,
                workflow_execution: Some(proto_common::WorkflowExecution {
                    workflow_id: child_workflow_id.0.clone(),
                    run_id: child_run_id.0.to_string(),
                }),
                workflow_type: Some(proto_common::WorkflowType {
                    name: workflow_type.0.clone(),
                }),
                header: header.as_ref().map(headers_from_domain),
            },
        ),
        HistoryEventKind::StartChildWorkflowExecutionFailed {
            child_workflow_id,
            initiated_event_id,
            namespace_id,
            namespace,
            workflow_type,
            cause,
        } => Attributes::StartChildWorkflowExecutionFailedEventAttributes(
            history::StartChildWorkflowExecutionFailedEventAttributes {
                namespace: namespace.clone().unwrap_or_default(),
                namespace_id: namespace_id.0.to_string(),
                workflow_id: child_workflow_id.0.clone(),
                workflow_type: Some(proto_common::WorkflowType {
                    name: workflow_type.0.clone(),
                }),
                cause: start_child_workflow_failed_cause_i32(cause),
                initiated_event_id: *initiated_event_id,
                ..Default::default()
            },
        ),
        HistoryEventKind::ChildWorkflowExecutionCompleted {
            child_workflow_id,
            namespace_id,
            namespace,
            child_run_id,
            workflow_type,
            result,
            initiated_event_id,
            started_event_id,
        } => Attributes::ChildWorkflowExecutionCompletedEventAttributes(
            history::ChildWorkflowExecutionCompletedEventAttributes {
                result: Some(payloads_from_domain(result)),
                namespace: namespace.clone().unwrap_or_default(),
                namespace_id: namespace_id.0.to_string(),
                initiated_event_id: *initiated_event_id,
                started_event_id: *started_event_id,
                workflow_execution: Some(proto_common::WorkflowExecution {
                    workflow_id: child_workflow_id.0.clone(),
                    run_id: opt_run_id(child_run_id),
                }),
                workflow_type: Some(proto_common::WorkflowType {
                    name: workflow_type.0.clone(),
                }),
                ..Default::default()
            },
        ),
        HistoryEventKind::ChildWorkflowExecutionFailed {
            child_workflow_id,
            namespace_id,
            namespace,
            child_run_id,
            workflow_type,
            retry_state,
            failure,
            initiated_event_id,
            started_event_id,
        } => Attributes::ChildWorkflowExecutionFailedEventAttributes(
            history::ChildWorkflowExecutionFailedEventAttributes {
                failure: Some(payload_to_failure(failure)),
                namespace: namespace.clone().unwrap_or_default(),
                namespace_id: namespace_id.0.to_string(),
                initiated_event_id: *initiated_event_id,
                started_event_id: *started_event_id,
                workflow_execution: Some(proto_common::WorkflowExecution {
                    workflow_id: child_workflow_id.0.clone(),
                    run_id: opt_run_id(child_run_id),
                }),
                workflow_type: Some(proto_common::WorkflowType {
                    name: workflow_type.0.clone(),
                }),
                retry_state: retry_state_i32(retry_state),
                ..Default::default()
            },
        ),
        HistoryEventKind::ChildWorkflowExecutionCanceled {
            child_workflow_id,
            namespace_id,
            namespace,
            child_run_id,
            workflow_type,
            details,
            initiated_event_id,
            started_event_id,
        } => Attributes::ChildWorkflowExecutionCanceledEventAttributes(
            history::ChildWorkflowExecutionCanceledEventAttributes {
                details: details.as_ref().map(payloads_from_domain),
                namespace: namespace.clone().unwrap_or_default(),
                namespace_id: namespace_id.0.to_string(),
                initiated_event_id: *initiated_event_id,
                started_event_id: *started_event_id,
                workflow_execution: Some(proto_common::WorkflowExecution {
                    workflow_id: child_workflow_id.0.clone(),
                    run_id: opt_run_id(child_run_id),
                }),
                workflow_type: Some(proto_common::WorkflowType {
                    name: workflow_type.0.clone(),
                }),
                ..Default::default()
            },
        ),
        HistoryEventKind::ChildWorkflowExecutionTerminated {
            child_workflow_id,
            namespace_id,
            namespace,
            workflow_type,
            initiated_event_id,
            started_event_id,
        } | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 {
            child_workflow_id,
            namespace_id,
            namespace,
            workflow_type,
            initiated_event_id,
            started_event_id, ..
        } => Attributes::ChildWorkflowExecutionTerminatedEventAttributes(
            history::ChildWorkflowExecutionTerminatedEventAttributes {
                namespace: namespace.clone().unwrap_or_default(),
                namespace_id: namespace_id.0.to_string(),
                initiated_event_id: *initiated_event_id,
                started_event_id: *started_event_id,
                workflow_execution: Some(proto_common::WorkflowExecution {
                    workflow_id: child_workflow_id.0.clone(),
                    run_id: event.kind.child_terminal_run_id().map(|id| id.0.to_string()).unwrap_or_default(),
                    ..Default::default()
                }),
                workflow_type: Some(proto_common::WorkflowType {
                    name: workflow_type.0.clone(),
                }),
                ..Default::default()
            },
        ),
        HistoryEventKind::ChildWorkflowExecutionTimedOut {
            child_workflow_id,
            namespace_id,
            namespace,
            workflow_type,
            retry_state,
            initiated_event_id,
            started_event_id,
        } | HistoryEventKind::ChildWorkflowExecutionTimedOutV2 {
            child_workflow_id,
            namespace_id,
            namespace,
            workflow_type,
            retry_state,
            initiated_event_id,
            started_event_id, ..
        } => Attributes::ChildWorkflowExecutionTimedOutEventAttributes(
            history::ChildWorkflowExecutionTimedOutEventAttributes {
                namespace: namespace.clone().unwrap_or_default(),
                namespace_id: namespace_id.0.to_string(),
                initiated_event_id: *initiated_event_id,
                started_event_id: *started_event_id,
                workflow_execution: Some(proto_common::WorkflowExecution {
                    workflow_id: child_workflow_id.0.clone(),
                    run_id: event.kind.child_terminal_run_id().map(|id| id.0.to_string()).unwrap_or_default(),
                    ..Default::default()
                }),
                workflow_type: Some(proto_common::WorkflowType {
                    name: workflow_type.0.clone(),
                }),
                retry_state: retry_state_i32(retry_state),
                ..Default::default()
            },
        ),
        HistoryEventKind::SignalExternalWorkflowExecutionInitiated {
            workflow_task_completed_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            signal_name,
            input,
            header,
            control,
        } | HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly {
            workflow_task_completed_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            signal_name,
            input,
            header,
            control,
        } => Attributes::SignalExternalWorkflowExecutionInitiatedEventAttributes(
            history::SignalExternalWorkflowExecutionInitiatedEventAttributes {
                child_workflow_only: event.kind.child_workflow_only(),
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                namespace: namespace.clone().unwrap_or_default(),
                namespace_id: namespace_id.0.to_string(),
                workflow_execution: Some(proto_common::WorkflowExecution {
                    workflow_id: target_workflow_id.0.clone(),
                    run_id: opt_run_id(target_run_id),
                }),
                signal_name: signal_name.clone(),
                input: Some(payloads_from_domain(input)),
                header: header.as_ref().map(headers_from_domain),
                control: control.clone(),
            },
        ),
        HistoryEventKind::ExternalWorkflowExecutionSignaled {
            initiated_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
        } | HistoryEventKind::ExternalWorkflowExecutionSignaledV2 {
            initiated_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
        ..
        } => Attributes::ExternalWorkflowExecutionSignaledEventAttributes(
            history::ExternalWorkflowExecutionSignaledEventAttributes {
                initiated_event_id: *initiated_event_id,
                namespace: namespace.clone().unwrap_or_default(),
                namespace_id: namespace_id.0.to_string(),
                workflow_execution: Some(proto_common::WorkflowExecution {
                    workflow_id: target_workflow_id.0.clone(),
                    run_id: opt_run_id(target_run_id),
                }),
                control: event.kind.external_resolution_metadata().map(|metadata| metadata.control.clone()).unwrap_or_default(),
                ..Default::default()
            },
        ),
        HistoryEventKind::SignalExternalWorkflowExecutionFailed {
            initiated_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            cause,
        } | HistoryEventKind::SignalExternalWorkflowExecutionFailedV2 {
            initiated_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            cause,
        ..
        } => Attributes::SignalExternalWorkflowExecutionFailedEventAttributes(
            history::SignalExternalWorkflowExecutionFailedEventAttributes {
                cause: signal_external_workflow_failed_cause_i32(cause),
                initiated_event_id: *initiated_event_id,
                namespace: namespace.clone().unwrap_or_default(),
                namespace_id: namespace_id.0.to_string(),
                workflow_execution: Some(proto_common::WorkflowExecution {
                    workflow_id: target_workflow_id.0.clone(),
                    run_id: opt_run_id(target_run_id),
                }),
                control: event.kind.external_resolution_metadata().map(|metadata| metadata.control.clone()).unwrap_or_default(),
                workflow_task_completed_event_id: event.kind.external_resolution_metadata().map_or(0, |metadata| metadata.workflow_task_completed_event_id),
                ..Default::default()
            },
        ),
        HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated {
            workflow_task_completed_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            control,
        } | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
            workflow_task_completed_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            control,
        }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
            workflow_task_completed_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            control,
            ..
        } => Attributes::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes(
            history::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes {
                reason: event.kind.external_cancel_reason().to_owned(),
                child_workflow_only: event.kind.child_workflow_only(),
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                namespace: namespace.clone().unwrap_or_default(),
                namespace_id: namespace_id.0.to_string(),
                workflow_execution: Some(proto_common::WorkflowExecution {
                    workflow_id: target_workflow_id.0.clone(),
                    run_id: opt_run_id(target_run_id),
                }),
                control: control.clone(),
            },
        ),
        HistoryEventKind::ExternalWorkflowExecutionCancelRequested {
            initiated_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
        } => Attributes::ExternalWorkflowExecutionCancelRequestedEventAttributes(
            history::ExternalWorkflowExecutionCancelRequestedEventAttributes {
                initiated_event_id: *initiated_event_id,
                namespace: namespace.clone().unwrap_or_default(),
                namespace_id: namespace_id.0.to_string(),
                workflow_execution: Some(proto_common::WorkflowExecution {
                    workflow_id: target_workflow_id.0.clone(),
                    run_id: opt_run_id(target_run_id),
                }),
                ..Default::default()
            },
        ),
        HistoryEventKind::RequestCancelExternalWorkflowExecutionFailed {
            initiated_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            cause,
        } | HistoryEventKind::RequestCancelExternalWorkflowExecutionFailedV2 {
            initiated_event_id,
            namespace_id,
            namespace,
            target_workflow_id,
            target_run_id,
            cause,
        ..
        } => Attributes::RequestCancelExternalWorkflowExecutionFailedEventAttributes(
            history::RequestCancelExternalWorkflowExecutionFailedEventAttributes {
                cause: cancel_external_workflow_failed_cause_i32(cause),
                initiated_event_id: *initiated_event_id,
                namespace: namespace.clone().unwrap_or_default(),
                namespace_id: namespace_id.0.to_string(),
                workflow_execution: Some(proto_common::WorkflowExecution {
                    workflow_id: target_workflow_id.0.clone(),
                    run_id: opt_run_id(target_run_id),
                }),
                control: event.kind.external_resolution_metadata().map(|metadata| metadata.control.clone()).unwrap_or_default(),
                workflow_task_completed_event_id: event.kind.external_resolution_metadata().map_or(0, |metadata| metadata.workflow_task_completed_event_id),
                ..Default::default()
            },
        ),
        HistoryEventKind::NexusOperationScheduled {
            workflow_task_completed_event_id,
            operation_id,
            endpoint,
            endpoint_id,
            service,
            operation,
            input,
            nexus_header,
            schedule_to_close_timeout,
            schedule_to_start_timeout,
            start_to_close_timeout,
        } => Attributes::NexusOperationScheduledEventAttributes(
            history::NexusOperationScheduledEventAttributes {
                // This same ID must identify every retry and the signal's
                // request reference (components/nexusoperations/workflow/commands.go:220-234 @ v1.32.0).
                request_id: operation_id.clone(),
                endpoint: endpoint.clone(),
                endpoint_id: endpoint_id.clone(),
                service: service.clone(),
                operation: operation.clone(),
                input: input.0.first().map(payload_from_domain),
                nexus_header: nexus_header.clone(),
                schedule_to_close_timeout: to_opt_proto_duration(*schedule_to_close_timeout),
                schedule_to_start_timeout: to_opt_proto_duration(*schedule_to_start_timeout),
                start_to_close_timeout: to_opt_proto_duration(*start_to_close_timeout),
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                ..Default::default()
            },
        ),
        HistoryEventKind::NexusOperationStarted {
            operation_id,
            scheduled_event_id,
            operation_token,
            links: _,
        } => Attributes::NexusOperationStartedEventAttributes(
            history::NexusOperationStartedEventAttributes {
                scheduled_event_id: *scheduled_event_id,
                request_id: operation_id.clone(),
                // operation_token (field 5) is the handler-issued token the caller
                // reads; operation_id (field 3, deprecated) carries the same value
                // for v0.4-era readers (`@ v1.31.0`).
                operation_token: operation_token.clone(),
                operation_id: operation_token.clone(),
                ..Default::default()
            },
        ),
        HistoryEventKind::NexusOperationCompleted {
            operation_id,
            scheduled_event_id,
            result,
            links: _,
        } => Attributes::NexusOperationCompletedEventAttributes(
            history::NexusOperationCompletedEventAttributes {
                request_id: operation_id.clone(),
                scheduled_event_id: *scheduled_event_id,
                result: result.0.first().map(payload_from_domain),
                ..Default::default()
            },
        ),
        HistoryEventKind::NexusOperationFailed {
            operation_id,
            scheduled_event_id,
            failure,
        } => Attributes::NexusOperationFailedEventAttributes(
            history::NexusOperationFailedEventAttributes {
                request_id: operation_id.clone(),
                scheduled_event_id: *scheduled_event_id,
                failure: Some(payload_to_failure(failure)),
                ..Default::default()
            },
        ),
        HistoryEventKind::NexusOperationCanceledWithFailure {
            operation_id,
            scheduled_event_id,
            failure,
        } => Attributes::NexusOperationCanceledEventAttributes(
            history::NexusOperationCanceledEventAttributes {
                request_id: operation_id.clone(),
                scheduled_event_id: *scheduled_event_id,
                failure: Some(payload_to_failure(failure)),
            },
        ),
        HistoryEventKind::NexusOperationCanceled {
            operation_id,
            scheduled_event_id,
            endpoint,
            service,
            operation,
            operation_token,
        } => Attributes::NexusOperationCanceledEventAttributes(
            history::NexusOperationCanceledEventAttributes {
                request_id: operation_id.clone(),
                scheduled_event_id: *scheduled_event_id,
                // Even without a handler failure the caller needs the operation
                // wrapper and a canceled cause to recognize Nexus cancellation
                // (components/nexusoperations/completion.go:90-114 and
                // components/nexusoperations/executors.go:944-960 @ v1.32.0).
                failure: Some(proto_failure::Failure {
                    message: "nexus operation completed unsuccessfully".to_string(),
                    failure_info: Some(
                        proto_failure::failure::FailureInfo::NexusOperationExecutionFailureInfo(
                            proto_failure::NexusOperationFailureInfo {
                                scheduled_event_id: *scheduled_event_id,
                                endpoint: endpoint.clone(),
                                service: service.clone(),
                                operation: operation.clone(),
                                operation_id: operation_token.clone(),
                                operation_token: operation_token.clone(),
                            },
                        ),
                    ),
                    cause: Some(Box::new(proto_failure::Failure {
                        message: "operation canceled".to_string(),
                        failure_info: Some(
                            proto_failure::failure::FailureInfo::CanceledFailureInfo(
                                proto_failure::CanceledFailureInfo::default(),
                            ),
                        ),
                        ..Default::default()
                    })),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ),
        HistoryEventKind::NexusOperationTimedOut {
            operation_id,
            scheduled_event_id,
            endpoint,
            service,
            operation,
            operation_token,
            timeout_type,
        } => Attributes::NexusOperationTimedOutEventAttributes(
            history::NexusOperationTimedOutEventAttributes {
                request_id: operation_id.clone(),
                scheduled_event_id: *scheduled_event_id,
                // v1.31.0 wraps a "operation timed out" TimeoutFailureInfo cause
                // inside the outer NexusOperationExecutionFailureInfo
                // (`createNexusOperationFailure` + `recordOperationTimeout` @ v1.31.0);
                // the conformance suite reads `.GetCause().GetTimeoutFailureInfo()`.
                failure: Some(proto_failure::Failure {
                    message: "nexus operation completed unsuccessfully".to_string(),
                    failure_info: Some(
                        proto_failure::failure::FailureInfo::NexusOperationExecutionFailureInfo(
                            proto_failure::NexusOperationFailureInfo {
                                scheduled_event_id: *scheduled_event_id,
                                endpoint: endpoint.clone(),
                                service: service.clone(),
                                operation: operation.clone(),
                                operation_id: operation_token.clone(),
                                operation_token: operation_token.clone(),
                            },
                        ),
                    ),
                    cause: Some(Box::new(proto_failure::Failure {
                        message: "operation timed out".to_string(),
                        failure_info: Some(
                            proto_failure::failure::FailureInfo::TimeoutFailureInfo(
                                proto_failure::TimeoutFailureInfo {
                                    timeout_type: nexus_timeout_type_i32(timeout_type),
                                    ..Default::default()
                                },
                            ),
                        ),
                        ..Default::default()
                    })),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ),
        HistoryEventKind::NexusOperationCancelRequested {
            scheduled_event_id,
            workflow_task_completed_event_id,
        } => {
            Attributes::NexusOperationCancelRequestedEventAttributes(
                history::NexusOperationCancelRequestedEventAttributes {
                    scheduled_event_id: *scheduled_event_id,
                    workflow_task_completed_event_id: *workflow_task_completed_event_id,
                },
            )
        }
        HistoryEventKind::NexusOperationCancelRequestCompleted {
            requested_event_id,
            scheduled_event_id,
        } => Attributes::NexusOperationCancelRequestCompletedEventAttributes(
            history::NexusOperationCancelRequestCompletedEventAttributes {
                requested_event_id: *requested_event_id,
                scheduled_event_id: *scheduled_event_id,
                ..Default::default()
            },
        ),
        HistoryEventKind::NexusOperationCancelRequestFailed {
            requested_event_id,
            scheduled_event_id,
            failure,
        } => Attributes::NexusOperationCancelRequestFailedEventAttributes(
            history::NexusOperationCancelRequestFailedEventAttributes {
                requested_event_id: *requested_event_id,
                scheduled_event_id: *scheduled_event_id,
                failure: Some(payload_to_failure(failure)),
                ..Default::default()
            },
        ),
        // The earlier form holds the update's id, name and arguments, which
        // are all of the request it can render.
        HistoryEventKind::WorkflowExecutionUpdateAccepted {
            update_id,
            update_name,
            input,
            accepted_request_sequencing_event_id,
        } => update_accepted_attributes(
            update_id,
            *accepted_request_sequencing_event_id,
            Some(update_request_to_proto(&AdmittedUpdateRequest::new(
                update_id.clone(),
                update_name.clone(),
                input.clone(),
            ))),
        ),
        HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
            update_id,
            update_name: _,
            accepted_request_sequencing_event_id,
            accepted_request,
        } => update_accepted_attributes(
            update_id,
            *accepted_request_sequencing_event_id,
            accepted_request.as_ref().map(update_request_to_proto),
        ),
        // The earlier form was written only by a reset's reapply, so its
        // origin is REAPPLY.
        HistoryEventKind::WorkflowExecutionUpdateAdmitted {
            update_id,
            update_name,
            input,
        } => Attributes::WorkflowExecutionUpdateAdmittedEventAttributes(
            history::WorkflowExecutionUpdateAdmittedEventAttributes {
                request: Some(update_request_to_proto(&AdmittedUpdateRequest::new(
                    update_id.clone(),
                    update_name.clone(),
                    input.clone(),
                ))),
                origin: enums::UpdateAdmittedEventOrigin::Reapply as i32,
            },
        ),
        // `CreateWorkflowExecutionUpdateAdmittedEvent` writes the request and
        // the origin (`service/history/historybuilder/event_factory.go:465-474
        // @ v1.32.0`).
        HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 { request, origin } => {
            Attributes::WorkflowExecutionUpdateAdmittedEventAttributes(
                history::WorkflowExecutionUpdateAdmittedEventAttributes {
                    request: Some(update_request_to_proto(request)),
                    origin: match origin {
                        UpdateAdmittedOrigin::Unspecified => {
                            enums::UpdateAdmittedEventOrigin::Unspecified
                        }
                        UpdateAdmittedOrigin::Reapply => enums::UpdateAdmittedEventOrigin::Reapply,
                    } as i32,
                },
            )
        }
        HistoryEventKind::WorkflowPropertiesModified {
            workflow_task_completed_event_id,
            patch,
        } => Attributes::WorkflowPropertiesModifiedEventAttributes(
            history::WorkflowPropertiesModifiedEventAttributes {
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                upserted_memo: Some(memo_patch_to_proto(patch)),
            },
        ),
        HistoryEventKind::UpsertWorkflowSearchAttributes {
            workflow_task_completed_event_id,
            patch,
        } => Attributes::UpsertWorkflowSearchAttributesEventAttributes(
            history::UpsertWorkflowSearchAttributesEventAttributes {
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                search_attributes: Some(search_attributes_patch_to_proto(patch)),
            },
        ),
        HistoryEventKind::WorkflowExecutionUpdateCompleted {
            update_id,
            result,
            accepted_event_id,
        } => {
            Attributes::WorkflowExecutionUpdateCompletedEventAttributes(
                history::WorkflowExecutionUpdateCompletedEventAttributes {
                    meta: Some(proto_update::Meta {
                        update_id: update_id.clone(),
                        identity: String::new(),
                    }),
                    outcome: Some(proto_update::Outcome {
                        value: Some(proto_update::outcome::Value::Success(payloads_from_domain(
                            result,
                        ))),
                    }),
                    accepted_event_id: *accepted_event_id,
                    ..Default::default()
                },
            )
        }
        // Failure-capable successor of the decode-only variant above (spec
        // speculative-wft K6, Req 7.2): serializes to the SAME public event
        // attributes, with the outcome's oneof carrying Success or Failure
        // (`CreateWorkflowExecutionUpdateCompletedEvent` writes
        // `Meta`, `Outcome`, `AcceptedEventId`, event_factory.go:442-456
        // @ v1.31.0).
        HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
            update_id,
            update_name: _,
            accepted_event_id,
            outcome,
        } => update_completed_attributes(update_id, "", *accepted_event_id, outcome),
        // The event's meta is the worker's response meta: the update's id and
        // the identity the worker sent
        // (`service/history/workflow/update/update.go:775-785`;
        // `service/history/historybuilder/event_factory.go:450-463
        // @ v1.32.0`).
        HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
            update_id,
            identity,
            update_name: _,
            accepted_event_id,
            outcome,
        } => update_completed_attributes(update_id, identity, *accepted_event_id, outcome),
        HistoryEventKind::WorkflowExecutionUpdateRejected {
            update_id,
            failure,
            rejected_request_message_id,
            rejected_request_sequencing_event_id,
        } => {
            Attributes::WorkflowExecutionUpdateRejectedEventAttributes(
                history::WorkflowExecutionUpdateRejectedEventAttributes {
                    protocol_instance_id: update_id.clone(),
                    rejected_request_message_id: rejected_request_message_id.clone(),
                    rejected_request_sequencing_event_id: *rejected_request_sequencing_event_id,
                    failure: Some(payload_to_failure(failure)),
                    ..Default::default()
                },
            )
        }
        // Only field 8 carries these callbacks. Setting the outer fields
        // would attach them to the workflow itself (service/history/workflow/update/update.go:487-494
        // and service/history/historybuilder/event_factory.go:413-429 @ v1.32.0).
        HistoryEventKind::WorkflowUpdateCallbacksAttached { workflow_update_options } => {
            Attributes::WorkflowExecutionOptionsUpdatedEventAttributes(
                history::WorkflowExecutionOptionsUpdatedEventAttributes {
                    workflow_update_options: workflow_update_options.iter().map(|entry|
                        history::workflow_execution_options_updated_event_attributes::WorkflowUpdateOptionsUpdate {
                            update_id: entry.update_id.clone(),
                            attached_request_id: entry.attached_request_id.clone(),
                            attached_completion_callbacks: decode_each(&entry.update_id, "attached_completion_callbacks", &entry.attached_completion_callbacks),
                        }
                    ).collect(),
                    ..Default::default()
                }
            )
        }
        HistoryEventKind::WorkflowExecutionOptionsUpdated {
            identity,
            versioning_override,
            completion_callbacks,
            attached_completion_callbacks,
            attached_links,
            attached_request_id,
            priority,
        } => {
            // Serialize the versioning override — the option `UpdateWorkflowExecutionOptions`
            // mutates. `Set` carries the value; `Clear` records `unset_versioning_override`
            // (matching v1.31.0's `AddWorkflowExecutionOptionsUpdatedEvent(override, unset…)`).
            let (versioning_override, unset_versioning_override) = match versioning_override {
                FieldChange::Set(value) => (Some(versioning_override_from_kernel(value)), false),
                FieldChange::Clear => (None, true),
                FieldChange::Unchanged => (None, false),
            };
            // v1.31.0 records the fully merged Priority value on every priority
            // mutation. A whole-field clear is represented by an absent value,
            // while nested clears remain an explicit zero/empty field in the
            // merged Priority (`updateworkflowoptions.MergeAndApply @ v1.31.0`).
            let priority = match priority {
                FieldChange::Set(value) => Some(priority_to_proto(value)),
                FieldChange::Clear | FieldChange::Unchanged => None,
            };
            // The on-conflict attachment fields land IN the attributes:
            // `CreateWorkflowExecutionOptionsUpdatedEvent` puts AttachedRequestId
            // and AttachedCompletionCallbacks into the event attributes
            // (`historybuilder/event_factory.go:413-414 @ v1.31.0`); an empty
            // string means the update attached no request id. Attached links are
            // event-level (`event.Links = links`, event_factory.go:419) and are
            // projected by `event_links`, not here. The `completion_callbacks`
            // FieldChange (a full replacement, distinct from attach) has no wire
            // field on these attributes.
            let _ = completion_callbacks;
            let _ = attached_links;
            Attributes::WorkflowExecutionOptionsUpdatedEventAttributes(
                history::WorkflowExecutionOptionsUpdatedEventAttributes {
                    identity: identity.clone(),
                    versioning_override,
                    unset_versioning_override,
                    attached_request_id: attached_request_id.clone().unwrap_or_default(),
                    attached_completion_callbacks: attached_completion_callbacks
                        .iter()
                        .map(completion_callback_to_proto)
                        .collect(),
                    priority,
                    ..Default::default()
                },
            )
        }
    }
}

/// History and options responses carry only the stored oneof. Describe
/// backfills legacy fields separately (common/worker_versioning/worker_versioning.go:1131-1156 @ v1.32.0).
pub(crate) fn versioning_override_from_kernel(
    value: &VersioningOverride,
) -> workflow_proto::VersioningOverride {
    match value {
        VersioningOverride::OneTime { target } => workflow_proto::VersioningOverride {
            r#override: Some(workflow_proto::versioning_override::Override::OneTime(
                workflow_proto::versioning_override::OneTimeOverride {
                    target_deployment_version: Some(deployment_version_to_proto(target)),
                },
            )),
            ..Default::default()
        },
        VersioningOverride::Pinned { version }
        | VersioningOverride::PinnedUnrecognised { version, .. } => {
            workflow_proto::VersioningOverride {
                r#override: Some(workflow_proto::versioning_override::Override::Pinned(
                    workflow_proto::versioning_override::PinnedOverride {
                        behavior: match value {
                            VersioningOverride::PinnedUnrecognised { behavior, .. } => *behavior,
                            _ => {
                                workflow_proto::versioning_override::PinnedOverrideBehavior::Pinned
                                    as i32
                            }
                        },
                        version: Some(deployment_version_to_proto(version)),
                    },
                )),
                ..Default::default()
            }
        }
        VersioningOverride::AutoUpgrade => workflow_proto::VersioningOverride {
            r#override: Some(workflow_proto::versioning_override::Override::AutoUpgrade(
                true,
            )),
            ..Default::default()
        },
    }
}

fn inherited_pinned_version(
    info: Option<&WorkflowVersioningInfo>,
) -> Option<deployment_proto::WorkerDeploymentVersion> {
    let info = info?;
    (info.behavior == VersioningBehavior::Pinned)
        .then(|| {
            info.deployment_version
                .as_ref()
                .map(deployment_version_to_proto)
        })
        .flatten()
}

fn inherited_auto_upgrade_info(
    info: Option<&WorkflowVersioningInfo>,
) -> Option<deployment_proto::InheritedAutoUpgradeInfo> {
    let info = info?;
    if info.behavior != VersioningBehavior::AutoUpgrade
        || info.revision_number == 0
        || info.deployment_version.is_none()
    {
        return None;
    }
    Some(deployment_proto::InheritedAutoUpgradeInfo {
        source_deployment_version: info
            .deployment_version
            .as_ref()
            .map(deployment_version_to_proto),
        source_deployment_revision_number: info.revision_number,
        continue_as_new_initial_versioning_behavior: continue_as_new_versioning_behavior_i32(
            info.continue_as_new_initial_versioning_behavior,
        ),
    })
}

fn declined_target_version_to_proto(
    info: &WorkflowVersioningInfo,
) -> Option<history::DeclinedTargetVersionUpgrade> {
    // A present wrapper can decline unversioned routing. It still carries
    // the revision (service/history/workflow/mutable_state_impl.go:2859-2865 @ v1.32.0).
    let deployment_version = match info.declined_target_version_upgrade.as_ref()? {
        VersionTarget::Unversioned => None,
        VersionTarget::Deployment(version) => Some(deployment_version_to_proto(version)),
    };
    Some(history::DeclinedTargetVersionUpgrade {
        deployment_version,
        revision_number: info.declined_revision,
    })
}

fn continue_as_new_versioning_behavior_i32(value: ContinueAsNewVersioningBehavior) -> i32 {
    match value {
        ContinueAsNewVersioningBehavior::Unspecified => {
            enums::ContinueAsNewVersioningBehavior::Unspecified as i32
        }
        ContinueAsNewVersioningBehavior::AutoUpgrade => {
            enums::ContinueAsNewVersioningBehavior::AutoUpgrade as i32
        }
        ContinueAsNewVersioningBehavior::UseRampingVersion => {
            enums::ContinueAsNewVersioningBehavior::UseRampingVersion as i32
        }
        ContinueAsNewVersioningBehavior::Unknown(value) => value,
    }
}

fn retry_policy_to_proto(rp: &tokeira_types::RetryPolicy) -> proto_common::RetryPolicy {
    proto_common::RetryPolicy {
        initial_interval: Some(to_proto_duration(rp.initial_interval)),
        backoff_coefficient: rp.backoff_coefficient,
        maximum_interval: to_opt_proto_duration(rp.maximum_interval),
        maximum_attempts: rp.maximum_attempts as i32,
        non_retryable_error_types: rp.non_retryable_error_types.clone(),
    }
}

fn versioning_behavior_to_proto(behavior: VersioningBehavior) -> i32 {
    match behavior {
        VersioningBehavior::Unspecified => enums::VersioningBehavior::Unspecified as i32,
        VersioningBehavior::Pinned => enums::VersioningBehavior::Pinned as i32,
        VersioningBehavior::AutoUpgrade => enums::VersioningBehavior::AutoUpgrade as i32,
    }
}

fn deployment_version_to_proto(
    version: &WorkerDeploymentVersionRef,
) -> deployment_proto::WorkerDeploymentVersion {
    deployment_proto::WorkerDeploymentVersion {
        build_id: version.build_id.clone(),
        deployment_name: version.deployment_name.clone(),
    }
}

fn continue_as_new_initiator_i32(initiator: &ContinueAsNewInitiator) -> i32 {
    use tokeira_proto::enums::ContinueAsNewInitiator as I;
    match initiator {
        ContinueAsNewInitiator::Workflow => I::Workflow as i32,
        ContinueAsNewInitiator::Retry => I::Retry as i32,
        ContinueAsNewInitiator::CronSchedule => I::CronSchedule as i32,
    }
}

fn retry_state_i32(s: &RetryState) -> i32 {
    use tokeira_proto::enums::RetryState as R;
    (match s {
        RetryState::InProgress => R::InProgress,
        RetryState::NonRetryableFailure => R::NonRetryableFailure,
        RetryState::Timeout => R::Timeout,
        RetryState::MaximumAttemptsReached => R::MaximumAttemptsReached,
        RetryState::RetryPolicyNotSet => R::RetryPolicyNotSet,
        RetryState::InternalServerError => R::InternalServerError,
        RetryState::CancelRequested => R::CancelRequested,
    }) as i32
}

fn wft_failed_cause_i32(c: &WorkflowTaskFailedCause) -> i32 {
    use tokeira_proto::enums::WorkflowTaskFailedCause as C;
    (match c {
        WorkflowTaskFailedCause::Reported(value) => return *value,
        WorkflowTaskFailedCause::NonDeterminismError => C::NonDeterministicError,
        WorkflowTaskFailedCause::BadScheduleActivityAttributes => C::BadScheduleActivityAttributes,
        WorkflowTaskFailedCause::BadStartTimerAttributes => C::BadStartTimerAttributes,
        WorkflowTaskFailedCause::BadCancelTimerAttributes => C::BadCancelTimerAttributes,
        WorkflowTaskFailedCause::BadRecordMarkerAttributes => C::BadRecordMarkerAttributes,
        WorkflowTaskFailedCause::UnhandledCommand => C::UnhandledCommand,
        WorkflowTaskFailedCause::BadRequestCancelActivityAttributes => {
            C::BadRequestCancelActivityAttributes
        }
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure => {
            C::WorkflowWorkerUnhandledFailure
        }
        WorkflowTaskFailedCause::BadSignalWorkflowExecutionAttributes => {
            C::BadSignalWorkflowExecutionAttributes
        }
        WorkflowTaskFailedCause::BadRequestCancelExternalWorkflowExecutionAttributes => {
            C::BadRequestCancelExternalWorkflowExecutionAttributes
        }
        WorkflowTaskFailedCause::ResetWorkflow => C::ResetWorkflow,
        WorkflowTaskFailedCause::ForceCloseCommand => C::ForceCloseCommand,
        WorkflowTaskFailedCause::GrpcMessageTooLarge => C::GrpcMessageTooLarge,
        // `WORKFLOW_TASK_FAILED_CAUSE_BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE
        // = 30` (failed_cause.proto; spec speculative-wft K5).
        WorkflowTaskFailedCause::BadUpdateWorkflowExecutionMessage => {
            C::BadUpdateWorkflowExecutionMessage
        }
        WorkflowTaskFailedCause::BadContinueAsNewAttributes => C::BadContinueAsNewAttributes,
        WorkflowTaskFailedCause::BadStartChildExecutionAttributes => {
            C::BadStartChildExecutionAttributes
        }
        WorkflowTaskFailedCause::BadSearchAttributes => C::BadSearchAttributes,
        WorkflowTaskFailedCause::PendingChildWorkflowsLimitExceeded => {
            C::PendingChildWorkflowsLimitExceeded
        }
        WorkflowTaskFailedCause::PendingActivitiesLimitExceeded => {
            C::PendingActivitiesLimitExceeded
        }
        WorkflowTaskFailedCause::PendingSignalsLimitExceeded => C::PendingSignalsLimitExceeded,
        WorkflowTaskFailedCause::PendingRequestCancelLimitExceeded => {
            C::PendingRequestCancelLimitExceeded
        }
        WorkflowTaskFailedCause::BadFailWorkflowExecutionAttributes => {
            C::BadFailWorkflowExecutionAttributes
        }
        WorkflowTaskFailedCause::BadModifyWorkflowPropertiesAttributes => {
            C::BadModifyWorkflowPropertiesAttributes
        }
        WorkflowTaskFailedCause::BadScheduleNexusOperationAttributes => {
            C::BadScheduleNexusOperationAttributes
        }
        WorkflowTaskFailedCause::PendingNexusOperationsLimitExceeded => {
            C::PendingNexusOperationsLimitExceeded
        }
    }) as i32
}

fn wft_timeout_i32(t: &WorkflowTaskTimeoutType) -> i32 {
    use tokeira_proto::enums::TimeoutType as T;
    (match t {
        WorkflowTaskTimeoutType::StartToClose => T::StartToClose,
        // Sticky schedule-to-start (raise S3) — the corpus asserts
        // `{"TimeoutType":2}` on the timed-out event.
        WorkflowTaskTimeoutType::ScheduleToStart => T::ScheduleToStart,
    }) as i32
}

fn parent_close_policy_i32(p: &ParentClosePolicy) -> i32 {
    use tokeira_proto::enums::ParentClosePolicy as P;
    (match p {
        ParentClosePolicy::Terminate => P::Terminate,
        ParentClosePolicy::RequestCancel => P::RequestCancel,
        ParentClosePolicy::Abandon => P::Abandon,
    }) as i32
}

fn activity_timeout_type_i32(timeout_type: &str) -> i32 {
    use tokeira_proto::enums::TimeoutType as T;
    match timeout_type {
        "START_TO_CLOSE" | "StartToClose" | "start_to_close" => T::StartToClose as i32,
        "SCHEDULE_TO_START" | "ScheduleToStart" | "schedule_to_start" => T::ScheduleToStart as i32,
        "SCHEDULE_TO_CLOSE" | "ScheduleToClose" | "schedule_to_close" => T::ScheduleToClose as i32,
        "HEARTBEAT" | "Heartbeat" | "heartbeat" => T::Heartbeat as i32,
        _ => T::Unspecified as i32,
    }
}

/// Map the kernel's typed Nexus timeout to the proto `enums.TimeoutType` carried
/// in the timeout failure's `TimeoutFailureInfo` (`executors.go:583-608 @ v1.31.0`).
fn nexus_timeout_type_i32(timeout_type: &tokeira_kernel::NexusTimeoutType) -> i32 {
    use tokeira_kernel::NexusTimeoutType as N;
    use tokeira_proto::enums::TimeoutType as T;
    match timeout_type {
        N::ScheduleToClose => T::ScheduleToClose as i32,
        N::ScheduleToStart => T::ScheduleToStart as i32,
        N::StartToClose => T::StartToClose as i32,
    }
}

fn start_child_workflow_failed_cause_i32(cause: &str) -> i32 {
    use tokeira_proto::enums::StartChildWorkflowExecutionFailedCause as C;
    match cause {
        "INVALID_VERSIONING_OVERRIDE" => C::InvalidVersioningOverride as i32,
        "WORKFLOW_ALREADY_EXISTS" | "WorkflowAlreadyExists" => C::WorkflowAlreadyExists as i32,
        "NAMESPACE_NOT_FOUND" | "NamespaceNotFound" => C::NamespaceNotFound as i32,
        _ => C::Unspecified as i32,
    }
}

fn signal_external_workflow_failed_cause_i32(cause: &str) -> i32 {
    use tokeira_proto::enums::SignalExternalWorkflowExecutionFailedCause as C;
    match cause {
        "EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND" | "ExternalWorkflowExecutionNotFound" => {
            C::ExternalWorkflowExecutionNotFound as i32
        }
        "NAMESPACE_NOT_FOUND" | "NamespaceNotFound" => C::NamespaceNotFound as i32,
        "SIGNAL_COUNT_LIMIT_EXCEEDED" | "SignalCountLimitExceeded" => {
            C::SignalCountLimitExceeded as i32
        }
        _ => C::Unspecified as i32,
    }
}

fn cancel_external_workflow_failed_cause_i32(cause: &str) -> i32 {
    use tokeira_proto::enums::CancelExternalWorkflowExecutionFailedCause as C;
    match cause {
        "EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND" | "ExternalWorkflowExecutionNotFound" => {
            C::ExternalWorkflowExecutionNotFound as i32
        }
        "NAMESPACE_NOT_FOUND" | "NamespaceNotFound" => C::NamespaceNotFound as i32,
        _ => C::Unspecified as i32,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use proptest::prelude::*;
    use prost::Message;
    use time::OffsetDateTime;
    use tokeira_kernel::{
        BasicKernel, Command, Kernel, ReplayContext, StartWorkflowTaskRequest,
        command::{ContinueAsNewInitiator, RetryState},
        event::{HistoryEvent, HistoryEventKind},
        state::{CallbackState, CallbackTrigger, ParentClosePolicy},
    };
    use tokeira_proto::{
        conversions::common::failure_to_payload,
        workflowservice::{PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedResponse},
    };
    use tokeira_types::{
        Headers, LogicalTaskSeq, Memo, NamespaceId, Payload, Payloads, RetryPolicy, RunId, RunKey,
        SearchAttributes, TaskQueueName, WorkerIdentity, WorkflowId, WorkflowType,
    };
    use uuid::Uuid;

    #[test]
    fn reported_causes_keep_the_wire_number_and_named_routes() {
        for value in (0..=41).chain([i32::MIN, -1, i32::MAX]) {
            let cause = crate::grpc::translate::wft_failed_cause_from_proto(value);
            assert_eq!(wft_failed_cause_i32(&cause), value);
            match value {
                36 => assert_eq!(cause, WorkflowTaskFailedCause::GrpcMessageTooLarge),
                0
                | 7
                | 9
                | 12
                | 13
                | 18
                | 19
                | 21
                | 22
                | 31
                | 34
                | 35
                | 37..=41
                | i32::MIN
                | -1
                | i32::MAX => assert_eq!(cause, WorkflowTaskFailedCause::Reported(value)),
                _ => assert!(!matches!(cause, WorkflowTaskFailedCause::Reported(_))),
            }
        }
        assert_eq!(
            WorkflowTaskFailedCause::Reported(38).as_str(),
            "ExternalStorageFailure"
        );
        assert_eq!(WorkflowTaskFailedCause::Reported(-42).as_str(), "-42");
    }

    fn arb_payloads() -> impl Strategy<Value = Payloads> {
        Just(Payloads::default())
    }

    fn arb_failure_payload() -> impl Strategy<Value = Payload> {
        "[a-z ]{0,20}".prop_map(|msg| {
            let failure = proto_failure::Failure {
                message: msg,
                ..Default::default()
            };
            failure_to_payload(&failure)
        })
    }

    fn arb_run_id() -> impl Strategy<Value = RunId> {
        any::<u128>().prop_map(|v| RunId(uuid::Uuid::from_u128(v)))
    }

    fn arb_opt_run_id() -> impl Strategy<Value = Option<RunId>> {
        proptest::option::of(arb_run_id())
    }

    fn arb_opt_duration() -> impl Strategy<Value = Option<time::Duration>> {
        proptest::option::of((0i64..1_000_000).prop_map(time::Duration::milliseconds))
    }

    fn arb_duration() -> impl Strategy<Value = time::Duration> {
        (0i64..1_000_000).prop_map(time::Duration::milliseconds)
    }

    fn arb_timestamp() -> impl Strategy<Value = OffsetDateTime> {
        (1i64..2_000_000_000).prop_map(|s| OffsetDateTime::from_unix_timestamp(s).unwrap())
    }

    fn arb_retry_policy() -> impl Strategy<Value = Option<RetryPolicy>> {
        proptest::option::of(
            (arb_duration(), 1.0f64..5.0, arb_opt_duration(), 0u32..10).prop_map(
                |(init, coeff, max, attempts)| RetryPolicy {
                    initial_interval: init,
                    backoff_coefficient: coeff,
                    maximum_interval: max,
                    maximum_attempts: attempts,
                    non_retryable_error_types: vec![],
                },
            ),
        )
    }

    fn arb_retry_state() -> impl Strategy<Value = RetryState> {
        prop_oneof![
            Just(RetryState::InProgress),
            Just(RetryState::NonRetryableFailure),
            Just(RetryState::Timeout),
            Just(RetryState::MaximumAttemptsReached),
            Just(RetryState::RetryPolicyNotSet),
            Just(RetryState::InternalServerError),
            Just(RetryState::CancelRequested),
        ]
    }

    fn arb_version_target_lineage() -> impl Strategy<Value = Option<VersionTarget>> {
        prop_oneof![
            Just(None),
            Just(Some(VersionTarget::Unversioned)),
            Just(Some(VersionTarget::Deployment(
                WorkerDeploymentVersionRef {
                    deployment_name: "deployment".into(),
                    build_id: "lineage".into(),
                }
            ))),
        ]
    }

    fn arb_continue_as_new_versioning_behavior()
    -> impl Strategy<Value = ContinueAsNewVersioningBehavior> {
        prop_oneof![
            Just(ContinueAsNewVersioningBehavior::Unspecified),
            Just(ContinueAsNewVersioningBehavior::AutoUpgrade),
            Just(ContinueAsNewVersioningBehavior::UseRampingVersion),
            (3i32..32).prop_map(ContinueAsNewVersioningBehavior::Unknown),
        ]
    }

    fn arb_headers() -> impl Strategy<Value = Option<tokeira_types::Headers>> {
        proptest::option::of(Just(tokeira_types::Headers(Default::default())))
    }

    fn arb_lifecycle_links() -> impl Strategy<Value = Vec<Link>> {
        prop::collection::vec(
            "[a-z]{1,12}".prop_map(|job_id| Link::BatchJob { job_id }),
            0..4,
        )
    }

    fn arb_history_event_kind() -> impl Strategy<Value = HistoryEventKind> {
        prop_oneof![
            (
                "[a-z]{1,6}",
                "[a-z]{1,6}",
                arb_payloads(),
                "[a-z]{1,8}",
                arb_opt_run_id(),
                arb_opt_run_id(),
                arb_retry_policy(),
                0u32..5,
                arb_opt_duration(),
                arb_opt_duration(),
                arb_duration(),
            )
                .prop_map(
                    |(wt, tq, input, rid, cont, first, rp, att, wet, wrt, wtt)| {
                        HistoryEventKind::WorkflowExecutionStarted {
                            initiator: None,
                            workflow_type: WorkflowType(wt),
                            task_queue: TaskQueueName(tq),
                            input,
                            header: None,
                            workflow_start_delay: None,
                            completion_callbacks: Vec::new(),
                            user_metadata: None,
                            links: Vec::new(),
                            memo: Memo::default(),
                            search_attributes: SearchAttributes::default(),
                            request_id: rid,
                            identity: "client".to_string(),
                            continued_execution_run_id: cont,
                            first_execution_run_id: first,
                            retry_policy: rp,
                            attempt: att,
                            workflow_execution_timeout: wet,
                            workflow_run_timeout: wrt,
                            workflow_task_timeout: wtt,
                            parent_workflow_id: None,
                            parent_run_id: None,
                            parent_namespace_id: None,
                            parent_namespace_name: None,
                            parent_initiated_event_id: 0,
                            root_workflow_id: None,
                            root_run_id: None,
                            original_execution_run_id: None,
                            continued_failure: None,
                            last_completion_result: None,
                            cron_schedule: None,
                            versioning_info: None,
                            worker_deployment_name: None,
                            priority: None,
                        }
                    }
                ),
            arb_payloads().prop_map(|r| {
                HistoryEventKind::WorkflowExecutionCompleted {
                    workflow_task_completed_event_id: 4,
                    result: r,
                    new_execution_run_id: None,
                }
            }),
            (arb_failure_payload(), arb_retry_state(), 0u32..5).prop_map(|(failure, rs, att)| {
                HistoryEventKind::WorkflowExecutionFailed {
                    workflow_task_completed_event_id: 4,
                    failure,
                    retry_state: rs,
                    attempt: att,
                    new_execution_run_id: None,
                }
            },),
            Just(HistoryEventKind::WorkflowExecutionCanceled {
                workflow_task_completed_event_id: 4,
                details: None,
            }),
            "[a-z]{1,8}".prop_map(|r| {
                HistoryEventKind::WorkflowExecutionTerminated {
                    reason: r,
                    details: None,
                    identity: "test".to_string(),
                    links: Vec::new(),
                }
            }),
            ("[a-z]{1,6}", arb_payloads(), "[a-z]{1,8}").prop_map(|(sn, input, rid)| {
                HistoryEventKind::WorkflowExecutionSignaled {
                    signal_name: sn,
                    input,
                    header: None,
                    links: Vec::new(),
                    request_id: rid,
                    identity: None,
                }
            }),
            (1u64..100, "[a-z]{1,6}", 1u32..5).prop_map(|(seq, tq, attempt)| {
                HistoryEventKind::WorkflowTaskScheduled {
                    logical_seq: LogicalTaskSeq(seq),
                    task_queue: TaskQueueName(tq),
                    workflow_task_timeout: time::Duration::seconds(30),
                    attempt,
                }
            }),
            (1u64..100, 1i64..100, 1u32..5).prop_map(|(seq, sched, att)| {
                HistoryEventKind::WorkflowTaskStarted {
                    worker_version: None,
                    build_id_redirect_counter: 0,
                    suggest_continue_as_new_reasons: Vec::new(),
                    logical_seq: LogicalTaskSeq(seq),
                    scheduled_event_id: sched,
                    attempt: att,
                    identity: WorkerIdentity("w".to_string()),
                    request_id: "start-req".to_string(),
                    history_size_bytes: 0,
                    suggest_continue_as_new: false,
                    target_worker_deployment_version_changed: false,
                    target_version_changed_enabled: false,
                    target_revision_number: 0,
                    target_deployment_version: None,
                }
            }),
            (1u64..100, 1i64..100, 1i64..100).prop_map(|(seq, sched, started)| {
                HistoryEventKind::WorkflowTaskCompleted {
                    logical_seq: LogicalTaskSeq(seq),
                    scheduled_event_id: sched,
                    started_event_id: started,
                    identity: WorkerIdentity("w".to_string()),
                    sdk_metadata: None,
                    metering_metadata: None,
                    worker_version: None,
                    versioning_behavior: VersioningBehavior::Unspecified,
                    deployment_version: None,
                    worker_deployment_name: None,
                }
            }),
            (
                "[a-z]{1,6}",
                "[a-z]{1,8}",
                "[a-z]{1,6}",
                arb_payloads(),
                arb_headers(),
                arb_retry_policy(),
                arb_opt_duration(),
                arb_opt_duration(),
                arb_opt_duration(),
                arb_opt_duration(),
            )
                .prop_map(|(aid, at, tq, input, hdr, rp, s2c, s2s, stc, hb)| {
                    HistoryEventKind::ActivityTaskScheduled {
                        use_workflow_build_id: false,
                        workflow_task_completed_event_id: 4,
                        activity_id: aid,
                        activity_type: at,
                        task_queue: TaskQueueName(tq),
                        input,
                        header: hdr,
                        retry_policy: rp,
                        schedule_to_close_timeout: s2c,
                        schedule_to_start_timeout: s2s,
                        start_to_close_timeout: stc,
                        heartbeat_timeout: hb,
                        priority: None,
                    }
                },),
            ("[a-z]{1,6}", arb_payloads()).prop_map(|(aid, result)| {
                HistoryEventKind::ActivityTaskCompleted {
                    activity_id: aid,
                    scheduled_event_id: 5,
                    started_event_id: 6,
                    identity: Some(WorkerIdentity("w".to_string())),
                    result,
                }
            }),
            ("[a-z]{1,6}", arb_failure_payload()).prop_map(|(aid, failure)| {
                HistoryEventKind::ActivityTaskFailed {
                    activity_id: aid,
                    scheduled_event_id: 5,
                    started_event_id: 6,
                    identity: Some(WorkerIdentity("w".to_string())),
                    retry_state: RetryState::RetryPolicyNotSet,
                    failure,
                }
            }),
            ("[a-z]{1,6}", 1i64..100, 1u32..5).prop_map(|(aid, sched, att)| {
                HistoryEventKind::ActivityTaskStarted {
                    activity_id: aid,
                    scheduled_event_id: sched,
                    attempt: att,
                    identity: WorkerIdentity("w".to_string()),
                    request_id: "activity-start".to_string(),
                    last_failure: None,
                }
            }),
            ("[a-z]{1,6}", arb_timestamp()).prop_map(|(tid, fire_at)| {
                HistoryEventKind::TimerStarted {
                    workflow_task_completed_event_id: 4,
                    timer_id: tid,
                    fire_at,
                }
            }),
            "[a-z]{1,6}".prop_map(|tid| HistoryEventKind::TimerFired {
                timer_id: tid,
                started_event_id: 5,
            }),
            "[a-z]{1,6}".prop_map(|tid| HistoryEventKind::TimerCanceled {
                workflow_task_completed_event_id: 4,
                timer_id: tid,
                started_event_id: 5,
            }),
            "[a-z]{1,6}".prop_map(|aid| {
                HistoryEventKind::ActivityTaskCancelRequested {
                    workflow_task_completed_event_id: 4,
                    activity_id: aid,
                    scheduled_event_id: 5,
                }
            }),
            ("[a-z]{1,6}", arb_run_id(), "[a-z]{1,6}", 1i64..100).prop_map(
                |(cwid, crid, wt, iei)| {
                    HistoryEventKind::ChildWorkflowExecutionStarted {
                        child_workflow_id: WorkflowId(cwid),
                        child_run_id: crid,
                        workflow_type: WorkflowType(wt),
                        initiated_event_id: iei,
                        namespace_id: None,
                        namespace: None,
                        header: None,
                    }
                },
            ),
            ("[a-z]{1,6}", arb_payloads(), 1i64..100, 1i64..100).prop_map(
                |(cwid, result, iei, sei)| {
                    HistoryEventKind::ChildWorkflowExecutionCompleted {
                        child_workflow_id: WorkflowId(cwid),
                        namespace_id: NamespaceId::new(),
                        namespace: Some("default".to_string()),
                        child_run_id: Some(RunId::new()),
                        workflow_type: WorkflowType("child".to_string()),
                        result,
                        initiated_event_id: iei,
                        started_event_id: sei,
                    }
                },
            ),
            ("[a-z]{1,6}", arb_failure_payload(), 1i64..100, 1i64..100).prop_map(
                |(cwid, failure, iei, sei)| {
                    HistoryEventKind::ChildWorkflowExecutionFailed {
                        child_workflow_id: WorkflowId(cwid),
                        namespace_id: NamespaceId::new(),
                        namespace: Some("default".to_string()),
                        child_run_id: Some(RunId::new()),
                        workflow_type: WorkflowType("child".to_string()),
                        retry_state: RetryState::RetryPolicyNotSet,
                        failure,
                        initiated_event_id: iei,
                        started_event_id: sei,
                    }
                },
            ),
            ("[a-z]{1,6}", 1i64..100, 1i64..100).prop_map(|(cwid, iei, sei)| {
                HistoryEventKind::ChildWorkflowExecutionCanceled {
                    child_workflow_id: WorkflowId(cwid),
                    namespace_id: NamespaceId::new(),
                    namespace: Some("default".to_string()),
                    child_run_id: Some(RunId::new()),
                    workflow_type: WorkflowType("child".to_string()),
                    details: None,
                    initiated_event_id: iei,
                    started_event_id: sei,
                }
            }),
            ("[a-z]{1,6}", 1i64..100, 1i64..100).prop_map(|(cwid, iei, sei)| {
                HistoryEventKind::ChildWorkflowExecutionTerminated {
                    child_workflow_id: WorkflowId(cwid),
                    namespace_id: NamespaceId::new(),
                    namespace: Some("default".to_string()),
                    workflow_type: WorkflowType("child".to_string()),
                    initiated_event_id: iei,
                    started_event_id: sei,
                }
            }),
            ("[a-z]{1,6}", 1i64..100, 1i64..100).prop_map(|(cwid, iei, sei)| {
                HistoryEventKind::ChildWorkflowExecutionTimedOut {
                    child_workflow_id: WorkflowId(cwid),
                    namespace_id: NamespaceId::new(),
                    namespace: Some("default".to_string()),
                    workflow_type: WorkflowType("child".to_string()),
                    retry_state: RetryState::Timeout,
                    initiated_event_id: iei,
                    started_event_id: sei,
                }
            }),
            (
                "[a-z]{1,6}",
                "[a-z]{1,6}",
                "[a-z]{1,6}",
                "[a-z]{1,6}",
                arb_payloads(),
                arb_opt_duration(),
            )
                .prop_map(|(oid, ep, svc, op, input, timeout)| {
                    HistoryEventKind::NexusOperationScheduled {
                        workflow_task_completed_event_id: 4,
                        operation_id: oid,
                        endpoint: ep,
                        endpoint_id: "endpoint-id".to_string(),
                        service: svc,
                        operation: op,
                        input,
                        nexus_header: std::collections::BTreeMap::new(),
                        schedule_to_close_timeout: timeout,
                        schedule_to_start_timeout: None,
                        start_to_close_timeout: None,
                    }
                }),
            ("[a-z]{1,6}", "[a-z]{1,6}", arb_payloads()).prop_map(|(uid, uname, input)| {
                HistoryEventKind::WorkflowExecutionUpdateAccepted {
                    update_id: uid,
                    update_name: uname,
                    input,
                    accepted_request_sequencing_event_id: 3,
                }
            }),
            ("[a-z]{1,6}", arb_payloads()).prop_map(|(uid, result)| {
                HistoryEventKind::WorkflowExecutionUpdateCompleted {
                    update_id: uid,
                    result,
                    accepted_event_id: 2,
                }
            }),
            ("[a-z]{1,6}", arb_failure_payload()).prop_map(|(uid, failure)| {
                HistoryEventKind::WorkflowExecutionUpdateRejected {
                    update_id: uid,
                    failure,
                    rejected_request_message_id: "msg".to_string(),
                    rejected_request_sequencing_event_id: 3,
                }
            }),
        ]
    }

    // Feature: v132-lifecycle-fidelity, Property 25: update event forms
    // The earlier forms render what they hold, an update's id, name and
    // arguments, and the current forms render the request and the worker's
    // identity (event_factory.go:432-474 @ v1.32.0).
    #[test]
    fn update_event_forms_render_what_they_hold() {
        let args = Payloads(vec![Payload::new(b"args".to_vec())]);
        let bare = proto_update::Request {
            meta: Some(proto_update::Meta {
                update_id: "update".into(),
                identity: String::new(),
            }),
            input: Some(proto_update::Input {
                header: None,
                name: "handler".into(),
                args: Some(payloads_from_domain(&args)),
            }),
            ..Default::default()
        };
        let render = |kind| {
            let mut history = history_to_proto(&[HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 9,
                happened_at: OffsetDateTime::UNIX_EPOCH,
                kind,
            }]);
            let event = history.events.remove(0);
            (event.event_type, event.attributes.expect("attributes"))
        };
        let accepted = |accepted_request| {
            (
                enums::EventType::WorkflowExecutionUpdateAccepted as i32,
                Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(
                    history::WorkflowExecutionUpdateAcceptedEventAttributes {
                        protocol_instance_id: "update".into(),
                        accepted_request_message_id: "update/request".into(),
                        accepted_request_sequencing_event_id: 4,
                        accepted_request,
                    },
                ),
            )
        };
        let admitted = |origin| {
            (
                enums::EventType::WorkflowExecutionUpdateAdmitted as i32,
                Attributes::WorkflowExecutionUpdateAdmittedEventAttributes(
                    history::WorkflowExecutionUpdateAdmittedEventAttributes {
                        request: Some(bare.clone()),
                        origin: origin as i32,
                    },
                ),
            )
        };
        let success = proto_update::outcome::Value::Success(payloads_from_domain(&args));
        let completed = |identity: &str, value: Option<proto_update::outcome::Value>| {
            (
                enums::EventType::WorkflowExecutionUpdateCompleted as i32,
                Attributes::WorkflowExecutionUpdateCompletedEventAttributes(
                    history::WorkflowExecutionUpdateCompletedEventAttributes {
                        meta: Some(proto_update::Meta {
                            update_id: "update".into(),
                            identity: identity.into(),
                        }),
                        outcome: Some(proto_update::Outcome { value }),
                        accepted_event_id: 8,
                    },
                ),
            )
        };
        let request = AdmittedUpdateRequest::new("update", "handler", args.clone());
        let outcome = tokeira_kernel::UpdateEventOutcome::Success(args.clone());

        assert_eq!(
            render(HistoryEventKind::WorkflowExecutionUpdateAccepted {
                update_id: "update".into(),
                update_name: "handler".into(),
                input: args.clone(),
                accepted_request_sequencing_event_id: 4,
            }),
            accepted(Some(bare.clone()))
        );
        assert_eq!(
            render(HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                update_id: "update".into(),
                update_name: "handler".into(),
                accepted_request_sequencing_event_id: 4,
                accepted_request: None,
            }),
            accepted(None)
        );
        assert_eq!(
            render(HistoryEventKind::WorkflowExecutionUpdateAdmitted {
                update_id: "update".into(),
                update_name: "handler".into(),
                input: args.clone(),
            }),
            admitted(enums::UpdateAdmittedEventOrigin::Reapply)
        );
        for (origin, rendered) in [
            (
                UpdateAdmittedOrigin::Unspecified,
                enums::UpdateAdmittedEventOrigin::Unspecified,
            ),
            (
                UpdateAdmittedOrigin::Reapply,
                enums::UpdateAdmittedEventOrigin::Reapply,
            ),
        ] {
            assert_eq!(
                render(HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
                    request: request.clone(),
                    origin,
                }),
                admitted(rendered)
            );
        }
        assert_eq!(
            render(HistoryEventKind::WorkflowExecutionUpdateCompletedV2 {
                update_id: "update".into(),
                update_name: "handler".into(),
                accepted_event_id: 8,
                outcome: outcome.clone(),
            }),
            completed("", Some(success.clone()))
        );
        assert_eq!(
            render(HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                update_id: "update".into(),
                identity: "worker".into(),
                update_name: "handler".into(),
                accepted_event_id: 8,
                outcome,
            }),
            completed("worker", Some(success))
        );
        // The outcome is set, and holds nothing.
        assert_eq!(
            render(HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                update_id: "update".into(),
                identity: "worker".into(),
                update_name: "handler".into(),
                accepted_event_id: 8,
                outcome: tokeira_kernel::UpdateEventOutcome::Empty,
            }),
            completed("worker", None)
        );
    }

    fn arb_history_event() -> impl Strategy<Value = HistoryEvent> {
        (1i64..10000, arb_timestamp(), arb_history_event_kind()).prop_map(|(eid, ts, kind)| {
            HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: eid,
                happened_at: ts,
                kind,
            }
        })
    }

    // Feature: history-delivery, Property 1:
    // History serialization round-trip
    // **Validates: Requirements 2.1, 2.2, 2.3, 2.4, 2.5, 2.6**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn prop_history_serialization_round_trip(event in arb_history_event()) {
            let proto = history_event_to_proto(&event);
            let bytes = proto.encode_to_vec();
            let decoded = history::HistoryEvent::decode(&bytes[..])
                .expect("decode should succeed");
            prop_assert_eq!(proto.event_id, decoded.event_id);
            prop_assert_eq!(proto.event_time, decoded.event_time);
            prop_assert_eq!(proto.event_type, decoded.event_type);
            prop_assert_eq!(proto.attributes, decoded.attributes);
            prop_assert_eq!(proto.links, decoded.links);

            let events = std::slice::from_ref(&event);
            let history_bytes = serialize_history(events);
            prop_assert_eq!(
                serialized_history_size_bytes(events),
                i64::try_from(history_bytes.len()).expect("test history length fits in i64")
            );
            prop_assert!(serialized_history_size_bytes(events) > 0);
        }
    }

    fn arb_recorded_reasons()
    -> impl Strategy<Value = Vec<tokeira_kernel::SuggestContinueAsNewReason>> {
        use tokeira_kernel::SuggestContinueAsNewReason as Reason;
        (any::<bool>(), any::<bool>(), any::<bool>()).prop_map(|(size, count, updates)| {
            let mut reasons = Vec::new();
            if size {
                reasons.push(Reason::HistorySizeTooLarge);
            }
            if count {
                reasons.push(Reason::TooManyHistoryEvents);
            }
            if updates {
                reasons.push(Reason::TooManyUpdates);
            }
            reasons
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(200))]

        // Feature: continue-as-new-advice, Property 7: wire round trip preserves the Advice
        #[test]
        fn started_event_advice_survives_the_wire(
            history_size_bytes in any::<i64>(),
            reasons in arb_recorded_reasons(),
        ) {
            let event = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 3,
                happened_at: OffsetDateTime::from_unix_timestamp(1_000).unwrap(),
                kind: HistoryEventKind::WorkflowTaskStarted {
                    worker_version: None,
                    build_id_redirect_counter: 0,
                    logical_seq: LogicalTaskSeq(1),
                    scheduled_event_id: 2,
                    attempt: 1,
                    identity: WorkerIdentity("w".to_string()),
                    request_id: "start-req".to_string(),
                    history_size_bytes,
                    suggest_continue_as_new: !reasons.is_empty(),
                    suggest_continue_as_new_reasons: reasons.clone(),
                    target_worker_deployment_version_changed: false,
                    target_version_changed_enabled: false,
                    target_revision_number: 0,
                    target_deployment_version: None,
                },
            };

            let bytes = history_event_to_proto(&event).encode_to_vec();
            let decoded = history::HistoryEvent::decode(&bytes[..]).expect("decode should succeed");
            let attrs = match decoded.attributes {
                Some(Attributes::WorkflowTaskStartedEventAttributes(attrs)) => attrs,
                other => {
                    return Err(TestCaseError::fail(format!("unexpected attributes: {other:?}")));
                }
            };

            prop_assert_eq!(attrs.history_size_bytes, history_size_bytes);
            prop_assert_eq!(attrs.suggest_continue_as_new, !reasons.is_empty());
            prop_assert_eq!(
                attrs.suggest_continue_as_new_reasons.is_empty(),
                !attrs.suggest_continue_as_new
            );
            let expected: Vec<i32> = reasons
                .iter()
                .map(|reason| suggest_continue_as_new_reason_to_proto(*reason) as i32)
                .collect();
            prop_assert_eq!(&attrs.suggest_continue_as_new_reasons, &expected);
            // Every emitted value is a declared member of the public enum, so an
            // SDK decodes the same reasons (`enums/v1/workflow.proto:208-226`).
            for value in &attrs.suggest_continue_as_new_reasons {
                prop_assert!(
                    tokeira_proto::enums::SuggestContinueAsNewReason::try_from(*value).is_ok()
                );
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: grpc-edge-transport, Property 7: Lifecycle link preservation
        #[test]
        fn lifecycle_links_project_on_outer_events(links in arb_lifecycle_links()) {
            let timestamp = OffsetDateTime::from_unix_timestamp(1_000).unwrap();
            let cancel = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 2,
                happened_at: timestamp,
                kind: HistoryEventKind::WorkflowExecutionCancelRequested {
                    reason: "cancel".to_string(),
                    external_workflow_execution: None,
                    external_initiated_event_id: 0,
                    identity: "client".to_string(),
                    request_id: "cancel-request".to_string(),
                    links: links.clone(),
                },
            };
            let terminate = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 3,
                happened_at: timestamp,
                kind: HistoryEventKind::WorkflowExecutionTerminated {
                    reason: "terminate".to_string(),
                    details: None,
                    identity: "client".to_string(),
                    links: links.clone(),
                },
            };
            let expected: Vec<_> = links.iter().map(link_to_proto).collect();

            prop_assert_eq!(history_event_to_proto(&cancel).links, expected.clone());
            prop_assert_eq!(history_event_to_proto(&terminate).links, expected);
        }
    }

    #[test]
    fn empty_history_produces_valid_proto() {
        let bytes = serialize_history(&[]);
        let decoded = history::History::decode(&bytes[..]).expect("decode should succeed");
        assert!(decoded.events.is_empty());
    }

    #[test]
    fn workflow_task_completed_serializes_metering_metadata() {
        let metering = proto_common::MeteringMetadata {
            nonfirst_local_activity_execution_attempts: 4,
        };
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 1,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowTaskCompleted {
                logical_seq: LogicalTaskSeq(1),
                scheduled_event_id: 2,
                started_event_id: 3,
                identity: WorkerIdentity("worker".to_string()),
                sdk_metadata: None,
                metering_metadata: Some(metering.encode_to_vec()),
                worker_version: None,
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
            },
        };

        match history_event_to_proto(&event).attributes.unwrap() {
            Attributes::WorkflowTaskCompletedEventAttributes(attrs) => {
                assert_eq!(attrs.metering_metadata, Some(metering));
            }
            other => panic!("unexpected attributes: {other:?}"),
        }
    }

    #[test]
    fn update_attachment_sets_only_nested_options_and_is_ignorable() {
        let callback = proto_common::Callback {
            variant: Some(proto_common::callback::Variant::Nexus(
                proto_common::callback::Nexus {
                    url: "https://callback.test".into(),
                    header: Default::default(),
                },
            )),
            links: vec![proto_common::Link::default()],
        };
        let event = history_event_to_proto(&HistoryEvent {
            kind: HistoryEventKind::WorkflowUpdateCallbacksAttached {
                workflow_update_options: vec![tokeira_kernel::WorkflowUpdateOptionsUpdate {
                    update_id: "update".into(),
                    attached_request_id: "second".into(),
                    attached_completion_callbacks: vec![callback.encode_to_vec(), Vec::new()],
                }],
            },
            ..options_updated_event()
        });
        assert!(event.worker_may_ignore);
        assert!(event.links.is_empty());
        assert_eq!(
            event.event_type,
            enums::EventType::WorkflowExecutionOptionsUpdated as i32
        );
        assert_eq!(event.attributes, Some(Attributes::WorkflowExecutionOptionsUpdatedEventAttributes(
            history::WorkflowExecutionOptionsUpdatedEventAttributes {
                workflow_update_options: vec![history::workflow_execution_options_updated_event_attributes::WorkflowUpdateOptionsUpdate {
                    update_id: "update".into(),
                    attached_request_id: "second".into(),
                    attached_completion_callbacks: vec![callback, proto_common::Callback::default()],
                }],
                ..Default::default()
            }
        )));
    }

    fn options_updated_event() -> HistoryEvent {
        HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 4,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowExecutionOptionsUpdated {
                identity: "operator".to_string(),
                versioning_override: tokeira_kernel::command::FieldChange::Unchanged,
                completion_callbacks: tokeira_kernel::command::FieldChange::Unchanged,
                attached_completion_callbacks: Vec::new(),
                attached_links: Vec::new(),
                attached_request_id: Some("req-attach".to_string()),
                priority: tokeira_kernel::command::FieldChange::Unchanged,
            },
        }
    }

    // Conformance guard: `WorkflowExecutionOptionsUpdated` has no SDK `ProcessEvent`
    // handler, so the worker fails replay with `ErrUnknownHistoryEvent` unless the
    // event is flagged ignorable. A UseExisting Nexus-caller attach records this
    // event against the running handler workflow, where it lands in worker-delivered
    // history. v1.31.0 sets `WorkerMayIgnore = true` on it
    // (CreateWorkflowExecutionOptionsUpdatedEvent, event_factory.go @ v1.31.0); we
    // must too, or the handler workflow never completes.
    #[test]
    fn options_updated_event_is_worker_ignorable() {
        let event = options_updated_event();

        assert!(
            history_event_to_proto(&event).worker_may_ignore,
            "OptionsUpdated must set worker_may_ignore so SDK replay tolerates it"
        );
    }

    // Feature: on-conflict attach history fidelity — the attach fields land in
    // the event attributes and the attached links on event-level links,
    // mirroring CreateWorkflowExecutionOptionsUpdatedEvent
    // (event_factory.go:413-419 @ v1.31.0).
    #[test]
    fn options_updated_event_projects_attach_fields() {
        let callback = tokeira_kernel::CompletionCallback {
            spec: tokeira_kernel::CallbackSpec::Nexus {
                url: "https://some-random-address".to_string(),
                header: std::collections::BTreeMap::new(),
            },
            links: Vec::new(),
            trigger: tokeira_kernel::CallbackTrigger::WorkflowClosed,
            registration_time: Some(OffsetDateTime::from_unix_timestamp(1000).unwrap()),
            state: tokeira_kernel::CallbackState::Standby,
            attempt: 0,
            last_attempt_failure: None,
            last_attempt_complete_time: None,
            next_attempt_at: None,
        };
        let link = tokeira_kernel::Link::WorkflowEvent {
            namespace: "ns".to_string(),
            workflow_id: "wf".to_string(),
            run_id: "run".to_string(),
            reference: None,
        };
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 3,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowExecutionOptionsUpdated {
                identity: "operator".to_string(),
                versioning_override: tokeira_kernel::command::FieldChange::Unchanged,
                completion_callbacks: tokeira_kernel::command::FieldChange::Unchanged,
                attached_completion_callbacks: vec![callback],
                attached_links: vec![link],
                attached_request_id: Some("req-attach".to_string()),
                priority: tokeira_kernel::command::FieldChange::Unchanged,
            },
        };

        let proto = history_event_to_proto(&event);
        let Some(
            history::history_event::Attributes::WorkflowExecutionOptionsUpdatedEventAttributes(
                attrs,
            ),
        ) = &proto.attributes
        else {
            panic!(
                "expected OptionsUpdated attributes, got {:?}",
                proto.attributes
            );
        };
        assert_eq!(attrs.attached_request_id, "req-attach");
        assert_eq!(attrs.attached_completion_callbacks.len(), 1);
        assert_eq!(proto.links.len(), 1);

        // No attach → empty attribute string (workflow_test.go:403 asserts Empty).
        let bare = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 3,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowExecutionOptionsUpdated {
                identity: String::new(),
                versioning_override: tokeira_kernel::command::FieldChange::Unchanged,
                completion_callbacks: tokeira_kernel::command::FieldChange::Unchanged,
                attached_completion_callbacks: Vec::new(),
                attached_links: Vec::new(),
                attached_request_id: None,
                priority: tokeira_kernel::command::FieldChange::Unchanged,
            },
        };
        let bare_proto = history_event_to_proto(&bare);
        let Some(
            history::history_event::Attributes::WorkflowExecutionOptionsUpdatedEventAttributes(
                bare_attrs,
            ),
        ) = &bare_proto.attributes
        else {
            panic!("expected OptionsUpdated attributes");
        };
        assert_eq!(bare_attrs.attached_request_id, "");
        assert!(bare_proto.links.is_empty());
    }

    // Negative control: ordinary events must not be ignorable, or workers would
    // silently skip real workflow-affecting history.
    #[test]
    fn ordinary_event_is_not_worker_ignorable() {
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 3,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowTaskStarted {
                worker_version: None,
                build_id_redirect_counter: 0,
                suggest_continue_as_new_reasons: Vec::new(),
                logical_seq: LogicalTaskSeq(1),
                scheduled_event_id: 2,
                attempt: 1,
                identity: WorkerIdentity("worker".to_string()),
                request_id: "req-1".to_string(),
                history_size_bytes: 0,
                suggest_continue_as_new: false,
                target_worker_deployment_version_changed: false,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
            },
        };

        assert!(!history_event_to_proto(&event).worker_may_ignore);
    }

    #[test]
    fn workflow_started_golden_example() {
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 1,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowExecutionStarted {
                initiator: None,
                workflow_type: WorkflowType("MyWorkflow".to_string()),
                task_queue: TaskQueueName("default".to_string()),
                input: Payloads::default(),
                header: None,
                workflow_start_delay: None,
                completion_callbacks: Vec::new(),
                user_metadata: None,
                links: Vec::new(),
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                request_id: "req-1".to_string(),
                identity: "client".to_string(),
                continued_execution_run_id: None,
                first_execution_run_id: None,
                retry_policy: None,
                attempt: 1,
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: time::Duration::seconds(10),
                parent_workflow_id: None,
                parent_run_id: None,
                parent_namespace_id: None,
                parent_namespace_name: None,
                parent_initiated_event_id: 0,
                root_workflow_id: None,
                root_run_id: None,
                original_execution_run_id: None,
                continued_failure: None,
                last_completion_result: None,
                cron_schedule: None,
                versioning_info: None,
                worker_deployment_name: None,
                priority: None,
            },
        };
        let proto = history_event_to_proto(&event);
        assert_eq!(proto.event_id, 1);
        assert_eq!(
            proto.event_type,
            tokeira_proto::enums::EventType::WorkflowExecutionStarted as i32
        );
        match proto.attributes.unwrap() {
            Attributes::WorkflowExecutionStartedEventAttributes(attrs) => {
                assert_eq!(attrs.workflow_type.unwrap().name, "MyWorkflow");
                let timeout = attrs.workflow_task_timeout.unwrap();
                assert_eq!(timeout.seconds, 10);
                assert!(!attrs.eager_execution_accepted);
            }
            other => panic!("unexpected attributes: {other:?}"),
        }

        let eager = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 1,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowExecutionStartedV2 {
                inherited_build_id: None,
                source_version_stamp: None,
                initiator: None,
                workflow_type: WorkflowType("MyWorkflow".to_string()),
                task_queue: TaskQueueName("default".to_string()),
                input: Payloads::default(),
                header: None,
                workflow_start_delay: None,
                completion_callbacks: Vec::new(),
                user_metadata: None,
                links: Vec::new(),
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                request_id: "req-1".to_string(),
                identity: "client".to_string(),
                continued_execution_run_id: None,
                first_execution_run_id: None,
                retry_policy: None,
                attempt: 1,
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: time::Duration::seconds(10),
                parent_workflow_id: None,
                parent_run_id: None,
                parent_namespace_id: None,
                parent_namespace_name: None,
                parent_initiated_event_id: 0,
                root_workflow_id: None,
                root_run_id: None,
                original_execution_run_id: None,
                continued_failure: None,
                last_completion_result: None,
                cron_schedule: None,
                versioning_info: None,
                worker_deployment_name: None,
                priority: None,
                eager_execution_accepted: true,
            },
        };
        let eager_proto = history_event_to_proto(&eager);
        match eager_proto.attributes.unwrap() {
            Attributes::WorkflowExecutionStartedEventAttributes(attrs) => {
                assert!(attrs.eager_execution_accepted);
            }
            other => panic!("unexpected attributes: {other:?}"),
        }
    }

    #[test]
    fn workflow_signaled_serializes_header_and_outer_links() {
        let mut header = BTreeMap::new();
        header.insert("x-signal".to_string(), Payload::new(b"metadata".to_vec()));
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 1,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowExecutionSignaled {
                signal_name: "poke".to_string(),
                input: Payloads::default(),
                header: Some(Headers(header)),
                links: vec![tokeira_kernel::state::Link::BatchJob {
                    job_id: "batch-1".to_string(),
                }],
                request_id: "signal-req".to_string(),
                identity: Some("client".to_string()),
            },
        };

        let proto = history_event_to_proto(&event);
        assert_eq!(proto.links.len(), 1);
        match proto.attributes.unwrap() {
            Attributes::WorkflowExecutionSignaledEventAttributes(attrs) => {
                assert!(attrs.header.is_some());
                assert_eq!(attrs.signal_name, "poke");
            }
            other => panic!("unexpected attributes: {other:?}"),
        }
    }

    #[test]
    fn workflow_started_serializes_start_metadata_fields() {
        let mut callback_header = BTreeMap::new();
        callback_header.insert("x-callback".to_string(), "value".to_string());
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 1,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowExecutionStarted {
                initiator: None,
                workflow_type: WorkflowType("MyWorkflow".to_string()),
                task_queue: TaskQueueName("default".to_string()),
                input: Payloads::default(),
                header: None,
                workflow_start_delay: Some(time::Duration::seconds(9)),
                completion_callbacks: vec![CompletionCallback {
                    spec: CallbackSpec::Nexus {
                        url: "https://callback.example/run".to_string(),
                        header: callback_header,
                    },
                    links: vec![Link::BatchJob {
                        job_id: "batch-1".to_string(),
                    }],
                    trigger: CallbackTrigger::WorkflowClosed,
                    registration_time: None,
                    state: CallbackState::Standby,
                    attempt: 0,
                    last_attempt_failure: None,
                    last_attempt_complete_time: None,
                    next_attempt_at: None,
                }],
                user_metadata: Some(UserMetadata {
                    summary: Some(Payload::new(b"summary".to_vec())),
                    details: Some(Payload::new(b"details".to_vec())),
                }),
                links: vec![Link::Activity {
                    namespace: "default".to_string(),
                    activity_id: "activity-1".to_string(),
                    run_id: "run-1".to_string(),
                }],
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                request_id: "req-1".to_string(),
                identity: "client".to_string(),
                continued_execution_run_id: None,
                first_execution_run_id: None,
                retry_policy: None,
                attempt: 1,
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: time::Duration::seconds(10),
                parent_workflow_id: None,
                parent_run_id: None,
                parent_namespace_id: None,
                parent_namespace_name: None,
                parent_initiated_event_id: 0,
                root_workflow_id: None,
                root_run_id: None,
                original_execution_run_id: None,
                continued_failure: None,
                last_completion_result: None,
                cron_schedule: None,
                versioning_info: None,
                worker_deployment_name: None,
                priority: Some(Priority {
                    priority_key: 2,
                    fairness_key: "tenant-a".to_string(),
                    fairness_weight: 1.5,
                }),
            },
        };

        let proto = history_event_to_proto(&event);
        assert_eq!(
            proto
                .user_metadata
                .as_ref()
                .and_then(|metadata| metadata.summary.as_ref())
                .map(|payload| payload.data.as_slice()),
            Some(&b"summary"[..])
        );
        assert_eq!(proto.links.len(), 1);
        match proto.attributes.unwrap() {
            Attributes::WorkflowExecutionStartedEventAttributes(attrs) => {
                assert_eq!(attrs.first_workflow_task_backoff.unwrap().seconds, 9);
                assert_eq!(attrs.completion_callbacks.len(), 1);
                assert!(
                    attrs.completion_callbacks[0]
                        .links
                        .first()
                        .and_then(|link| link.variant.as_ref())
                        .is_some()
                );
                let priority = attrs.priority.unwrap();
                assert_eq!(priority.priority_key, 2);
                assert_eq!(priority.fairness_key, "tenant-a");
                assert_eq!(priority.fairness_weight, 1.5);
            }
            other => panic!("unexpected attributes: {other:?}"),
        }
    }

    #[test]
    fn cron_schedule_field_set() {
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 1,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowExecutionStarted {
                initiator: None,
                workflow_type: WorkflowType("ScheduledWorkflow".to_string()),
                task_queue: TaskQueueName("default".to_string()),
                input: Payloads::default(),
                header: None,
                workflow_start_delay: None,
                completion_callbacks: Vec::new(),
                user_metadata: None,
                links: Vec::new(),
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                request_id: "req-1".to_string(),
                identity: "client".to_string(),
                continued_execution_run_id: None,
                first_execution_run_id: None,
                retry_policy: None,
                attempt: 1,
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: time::Duration::seconds(10),
                parent_workflow_id: None,
                parent_run_id: None,
                parent_namespace_id: None,
                parent_namespace_name: None,
                parent_initiated_event_id: 0,
                root_workflow_id: None,
                root_run_id: None,
                original_execution_run_id: None,
                continued_failure: None,
                last_completion_result: None,
                cron_schedule: Some("schedule-a".to_string()),
                versioning_info: None,
                worker_deployment_name: None,
                priority: None,
            },
        };

        match history_event_to_proto(&event).attributes.unwrap() {
            Attributes::WorkflowExecutionStartedEventAttributes(attrs) => {
                assert_eq!(attrs.cron_schedule, "schedule-a");
            }
            other => panic!("unexpected attributes: {other:?}"),
        }
    }

    #[test]
    fn non_schedule_start_empty_cron() {
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 1,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowExecutionStarted {
                initiator: None,
                workflow_type: WorkflowType("NormalWorkflow".to_string()),
                task_queue: TaskQueueName("default".to_string()),
                input: Payloads::default(),
                header: None,
                workflow_start_delay: None,
                completion_callbacks: Vec::new(),
                user_metadata: None,
                links: Vec::new(),
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                request_id: "req-1".to_string(),
                identity: "client".to_string(),
                continued_execution_run_id: None,
                first_execution_run_id: None,
                retry_policy: None,
                attempt: 1,
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: time::Duration::seconds(10),
                parent_workflow_id: None,
                parent_run_id: None,
                parent_namespace_id: None,
                parent_namespace_name: None,
                parent_initiated_event_id: 0,
                root_workflow_id: None,
                root_run_id: None,
                original_execution_run_id: None,
                continued_failure: None,
                last_completion_result: None,
                cron_schedule: None,
                versioning_info: None,
                worker_deployment_name: None,
                priority: None,
            },
        };

        match history_event_to_proto(&event).attributes.unwrap() {
            Attributes::WorkflowExecutionStartedEventAttributes(attrs) => {
                assert!(attrs.cron_schedule.is_empty());
            }
            other => panic!("unexpected attributes: {other:?}"),
        }
    }

    #[test]
    fn activity_scheduled_golden_example() {
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 5,
            happened_at: OffsetDateTime::from_unix_timestamp(2000).unwrap(),
            kind: HistoryEventKind::ActivityTaskScheduled {
                use_workflow_build_id: false,
                workflow_task_completed_event_id: 4,
                activity_id: "act-1".to_string(),
                activity_type: "activity-type".to_string(),
                task_queue: TaskQueueName("q".to_string()),
                input: Payloads::default(),
                header: None,
                retry_policy: None,
                schedule_to_close_timeout: Some(time::Duration::seconds(30)),
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
                heartbeat_timeout: None,
                priority: None,
            },
        };
        let proto = history_event_to_proto(&event);
        assert_eq!(
            proto.event_type,
            tokeira_proto::enums::EventType::ActivityTaskScheduled as i32
        );
        match proto.attributes.unwrap() {
            Attributes::ActivityTaskScheduledEventAttributes(attrs) => {
                assert_eq!(attrs.activity_id, "act-1");
                let timeout = attrs.schedule_to_close_timeout.unwrap();
                assert_eq!(timeout.seconds, 30);
            }
            other => panic!("unexpected attributes: {other:?}"),
        }
    }

    #[test]
    fn timer_started_golden_example() {
        let fire_at = OffsetDateTime::from_unix_timestamp(5000).unwrap();
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 10,
            happened_at: OffsetDateTime::from_unix_timestamp(4000).unwrap(),
            kind: HistoryEventKind::TimerStarted {
                workflow_task_completed_event_id: 4,
                timer_id: "t1".to_string(),
                fire_at,
            },
        };
        let proto = history_event_to_proto(&event);
        assert_eq!(
            proto.event_type,
            tokeira_proto::enums::EventType::TimerStarted as i32
        );
        match proto.attributes.unwrap() {
            Attributes::TimerStartedEventAttributes(attrs) => {
                assert_eq!(attrs.timer_id, "t1");
            }
            other => panic!("unexpected attributes: {other:?}"),
        }
    }

    fn child_initiated_event() -> HistoryEvent {
        HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 20,
            happened_at: OffsetDateTime::from_unix_timestamp(3000).unwrap(),
            kind: HistoryEventKind::StartChildWorkflowExecutionInitiated {
                workflow_task_completed_event_id: 4,
                child_workflow_id: WorkflowId("child-1".to_string()),
                workflow_type: WorkflowType("ChildWf".to_string()),
                task_queue: TaskQueueName("child-q".to_string()),
                input: Payloads::default(),
                namespace_id: NamespaceId(uuid::Uuid::nil()),
                namespace: None,
                header: None,
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: time::Duration::seconds(10),
                retry_policy: None,
                cron_schedule: None,
                parent_close_policy: ParentClosePolicy::Terminate,
                priority: None,
            },
        }
    }

    #[test]
    fn child_workflow_golden_example() {
        let event = child_initiated_event();
        let proto = history_event_to_proto(&event);
        assert_eq!(
            proto.event_type,
            tokeira_proto::enums::EventType::StartChildWorkflowExecutionInitiated as i32
        );
        match proto.attributes.unwrap() {
            Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(attrs) => {
                assert_eq!(attrs.workflow_id, "child-1");
                assert_eq!(attrs.workflow_type.unwrap().name, "ChildWf");
            }
            other => panic!("unexpected attributes: {other:?}"),
        }
    }

    fn make_failure_payload(failure: &proto_failure::Failure) -> Payload {
        failure_to_payload(failure)
    }

    fn arb_proto_failure() -> impl Strategy<Value = proto_failure::Failure> {
        (
            "[a-z ]{0,20}",
            "[a-z]{0,10}",
            "[a-z\n]{0,30}",
            prop_oneof![
                Just(None),
                "[a-z]{0,10}".prop_map(|t| Some(
                    proto_failure::failure::FailureInfo::ApplicationFailureInfo(
                        proto_failure::ApplicationFailureInfo {
                            r#type: t,
                            non_retryable: false,
                            ..Default::default()
                        },
                    )
                )),
            ],
        )
            .prop_map(
                |(msg, source, stack, failure_info)| proto_failure::Failure {
                    message: msg,
                    source,
                    stack_trace: stack,
                    failure_info,
                    ..Default::default()
                },
            )
    }

    // ── Property 2: WorkflowExecutionFailed preserves failure ──
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_workflow_execution_failed_preserves_failure(
            failure in arb_proto_failure(),
            retry_state in arb_retry_state(),
            attempt in 0u32..5,
        ) {
            let payload = make_failure_payload(&failure);
            let event = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 1,
                happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
                kind: HistoryEventKind::WorkflowExecutionFailed {
                    workflow_task_completed_event_id: 4,
                    failure: payload,
                    retry_state,
                    attempt,
                    new_execution_run_id: None,
                },
            };
            let proto = history_event_to_proto(&event);
            match proto.attributes.unwrap() {
                Attributes::WorkflowExecutionFailedEventAttributes(attrs) => {
                    let proto_failure = attrs.failure.unwrap();
                    prop_assert_eq!(proto_failure.message, failure.message);
                    prop_assert_eq!(
                        proto_failure.failure_info.is_some(),
                        failure.failure_info.is_some()
                    );
                }
                other => panic!("unexpected attributes: {other:?}"),
            }
        }

        // ── Property 3: ActivityTaskFailed preserves failure ──
        #[test]
        fn prop_activity_task_failed_preserves_failure(
            failure in arb_proto_failure(),
        ) {
            let payload = make_failure_payload(&failure);
            let event = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 7,
                happened_at: OffsetDateTime::from_unix_timestamp(2000).unwrap(),
                kind: HistoryEventKind::ActivityTaskFailed {
                    activity_id: "act-1".to_string(),
                    scheduled_event_id: 5,
                    started_event_id: 6,
                    identity: Some(WorkerIdentity("worker".to_string())),
                    retry_state: RetryState::RetryPolicyNotSet,
                    failure: payload,
                },
            };
            let proto = history_event_to_proto(&event);
            match proto.attributes.unwrap() {
                Attributes::ActivityTaskFailedEventAttributes(attrs) => {
                    let proto_failure = attrs.failure.unwrap();
                    prop_assert_eq!(proto_failure.message, failure.message);
                    prop_assert_eq!(
                        proto_failure.failure_info.is_some(),
                        failure.failure_info.is_some()
                    );
                }
                other => panic!("unexpected attributes: {other:?}"),
            }
        }

        // ── Property 4: ChildWorkflowExecutionFailed preserves failure ──
        #[test]
        fn prop_child_workflow_failed_preserves_failure(
            failure in arb_proto_failure(),
        ) {
            let payload = make_failure_payload(&failure);
            let event = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 15,
                happened_at: OffsetDateTime::from_unix_timestamp(3000).unwrap(),
                kind: HistoryEventKind::ChildWorkflowExecutionFailed {
                    child_workflow_id: WorkflowId("child-1".to_string()),
                    namespace_id: NamespaceId(uuid::Uuid::nil()),
                    namespace: None,
                    child_run_id: Some(RunId::new()),
                    workflow_type: WorkflowType("ChildWf".to_string()),
                    retry_state: RetryState::RetryPolicyNotSet,
                    failure: payload,
                    initiated_event_id: 10,
                    started_event_id: 11,
                },
            };
            let proto = history_event_to_proto(&event);
            match proto.attributes.unwrap() {
                Attributes::ChildWorkflowExecutionFailedEventAttributes(attrs) => {
                    let proto_failure = attrs.failure.unwrap();
                    prop_assert_eq!(proto_failure.message, failure.message);
                    prop_assert_eq!(
                        proto_failure.failure_info.is_some(),
                        failure.failure_info.is_some()
                    );
                }
                other => panic!("unexpected attributes: {other:?}"),
            }
        }

        // ── Property 5: WorkflowTaskFailed preserves failure ──
        #[test]
        fn prop_workflow_task_failed_preserves_failure(
            failure in arb_proto_failure(),
        ) {
            let payload = make_failure_payload(&failure);
            let event = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 8,
                happened_at: OffsetDateTime::from_unix_timestamp(2000).unwrap(),
                kind: HistoryEventKind::WorkflowTaskFailed {
                    logical_seq: LogicalTaskSeq(1),
                    scheduled_event_id: 5,
                    started_event_id: 6,
                    failure_cause: tokeira_kernel::command::WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
                    failure_details: Some(payload),
                    identity: WorkerIdentity("w".to_string()),
                    base_run_id: None,
                    new_run_id: None,
                    fork_event_version: None,
                    fork_event_id: None,
                },
            };
            let proto = history_event_to_proto(&event);
            match proto.attributes.unwrap() {
                Attributes::WorkflowTaskFailedEventAttributes(attrs) => {
                    let proto_failure = attrs.failure.unwrap();
                    prop_assert_eq!(proto_failure.message, failure.message);
                    prop_assert_eq!(
                        proto_failure.failure_info.is_some(),
                        failure.failure_info.is_some()
                    );
                }
                other => panic!("unexpected attributes: {other:?}"),
            }
        }

        // ── Property 6: All failure-bearing events preserve failure_info ──
        #[test]
        fn prop_all_failure_events_preserve_failure_info(
            failure in arb_proto_failure(),
            variant in 0u8..5,
        ) {
            let payload = make_failure_payload(&failure);
            let kind = match variant {
                0 => HistoryEventKind::WorkflowExecutionFailed {
                    workflow_task_completed_event_id: 4,
                    failure: payload,
                    retry_state: RetryState::InProgress,
                    attempt: 1,
                    new_execution_run_id: None,
                },
                1 => HistoryEventKind::ActivityTaskFailed {
                    activity_id: "act-1".to_string(),
                    scheduled_event_id: 5,
                    started_event_id: 6,
                    identity: Some(WorkerIdentity("worker".to_string())),
                    retry_state: RetryState::RetryPolicyNotSet,
                    failure: payload,
                },
                2 => HistoryEventKind::ChildWorkflowExecutionFailed {
                    child_workflow_id: WorkflowId("child-1".to_string()),
                    namespace_id: NamespaceId(uuid::Uuid::nil()),
                    namespace: None,
                    child_run_id: Some(RunId::new()),
                    workflow_type: WorkflowType("ChildWf".to_string()),
                    retry_state: RetryState::RetryPolicyNotSet,
                    failure: payload,
                    initiated_event_id: 10,
                    started_event_id: 11,
                },
                3 => HistoryEventKind::NexusOperationFailed {
                    operation_id: "op-1".to_string(),
                    scheduled_event_id: 10,
                    failure: payload,
                },
                _ => HistoryEventKind::WorkflowExecutionUpdateRejected {
                    update_id: "update-1".to_string(),
                    failure: payload,
                    rejected_request_message_id: "msg".to_string(),
                    rejected_request_sequencing_event_id: 3,
                },
            };
            let event = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 1,
                happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
                kind,
            };
            let proto = history_event_to_proto(&event);
            let has_failure_info = failure.failure_info.is_some();
            let proto_has_failure_info = match proto.attributes.unwrap() {
                Attributes::WorkflowExecutionFailedEventAttributes(a) => {
                    a.failure.unwrap().failure_info.is_some()
                }
                Attributes::ActivityTaskFailedEventAttributes(a) => {
                    a.failure.unwrap().failure_info.is_some()
                }
                Attributes::ChildWorkflowExecutionFailedEventAttributes(a) => {
                    a.failure.unwrap().failure_info.is_some()
                }
                Attributes::NexusOperationFailedEventAttributes(a) => {
                    a.failure.unwrap().failure_info.is_some()
                }
                Attributes::WorkflowExecutionUpdateRejectedEventAttributes(a) => {
                    a.failure.unwrap().failure_info.is_some()
                }
                other => panic!("unexpected attributes: {other:?}"),
            };
            prop_assert_eq!(has_failure_info, proto_has_failure_info);
        }
    }

    // ── Task 10: Golden unit tests ──

    #[test]
    fn golden_workflow_execution_failed_with_application_failure_info() {
        let failure = proto_failure::Failure {
            message: "something went wrong".to_string(),
            stack_trace: "at main.rs:42".to_string(),
            failure_info: Some(proto_failure::failure::FailureInfo::ApplicationFailureInfo(
                proto_failure::ApplicationFailureInfo {
                    r#type: "MyAppError".to_string(),
                    non_retryable: true,
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 5,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowExecutionFailed {
                workflow_task_completed_event_id: 4,
                failure: make_failure_payload(&failure),
                retry_state: RetryState::NonRetryableFailure,
                attempt: 1,
                new_execution_run_id: None,
            },
        };
        let proto = history_event_to_proto(&event);
        match proto.attributes.unwrap() {
            Attributes::WorkflowExecutionFailedEventAttributes(attrs) => {
                let f = attrs.failure.unwrap();
                assert_eq!(f.message, "something went wrong");
                assert_eq!(f.stack_trace, "at main.rs:42");
                match f.failure_info.unwrap() {
                    proto_failure::failure::FailureInfo::ApplicationFailureInfo(info) => {
                        assert_eq!(info.r#type, "MyAppError");
                        assert!(info.non_retryable);
                    }
                    other => panic!("unexpected failure_info: {other:?}"),
                }
            }
            other => panic!("unexpected attributes: {other:?}"),
        }
    }

    #[test]
    fn golden_activity_task_failed_with_cause_chain() {
        let cause = proto_failure::Failure {
            message: "root cause".to_string(),
            failure_info: Some(proto_failure::failure::FailureInfo::ApplicationFailureInfo(
                proto_failure::ApplicationFailureInfo {
                    r#type: "RootError".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let failure = proto_failure::Failure {
            message: "activity failed".to_string(),
            cause: Some(Box::new(cause)),
            failure_info: Some(proto_failure::failure::FailureInfo::ApplicationFailureInfo(
                proto_failure::ApplicationFailureInfo {
                    r#type: "ActivityError".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 7,
            happened_at: OffsetDateTime::from_unix_timestamp(2000).unwrap(),
            kind: HistoryEventKind::ActivityTaskFailed {
                activity_id: "act-1".to_string(),
                scheduled_event_id: 5,
                started_event_id: 6,
                identity: Some(WorkerIdentity("worker".to_string())),
                retry_state: RetryState::RetryPolicyNotSet,
                failure: make_failure_payload(&failure),
            },
        };
        let proto = history_event_to_proto(&event);
        match proto.attributes.unwrap() {
            Attributes::ActivityTaskFailedEventAttributes(attrs) => {
                let f = attrs.failure.unwrap();
                assert_eq!(f.message, "activity failed");
                assert!(f.failure_info.is_some());
                let c = f.cause.unwrap();
                assert_eq!(c.message, "root cause");
                assert!(c.failure_info.is_some());
            }
            other => panic!("unexpected attributes: {other:?}"),
        }
    }

    #[test]
    fn golden_workflow_task_failed_with_failure_details() {
        let failure = proto_failure::Failure {
            message: "non-determinism detected".to_string(),
            failure_info: Some(proto_failure::failure::FailureInfo::ApplicationFailureInfo(
                proto_failure::ApplicationFailureInfo {
                    r#type: "NonDeterminismError".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 8,
            happened_at: OffsetDateTime::from_unix_timestamp(2000).unwrap(),
            kind: HistoryEventKind::WorkflowTaskFailed {
                logical_seq: LogicalTaskSeq(1),
                scheduled_event_id: 5,
                started_event_id: 6,
                failure_cause:
                    tokeira_kernel::command::WorkflowTaskFailedCause::NonDeterminismError,
                failure_details: Some(make_failure_payload(&failure)),
                identity: WorkerIdentity("w".to_string()),
                base_run_id: None,
                new_run_id: None,
                fork_event_version: None,
                fork_event_id: None,
            },
        };
        let proto = history_event_to_proto(&event);
        match proto.attributes.unwrap() {
            Attributes::WorkflowTaskFailedEventAttributes(attrs) => {
                let f = attrs.failure.unwrap();
                assert_eq!(f.message, "non-determinism detected");
                assert!(f.failure_info.is_some());
            }
            other => panic!("unexpected attributes: {other:?}"),
        }
    }

    #[test]
    fn golden_marker_recorded_with_failure() {
        let failure = proto_failure::Failure {
            message: "marker failure".to_string(),
            failure_info: Some(proto_failure::failure::FailureInfo::ApplicationFailureInfo(
                proto_failure::ApplicationFailureInfo {
                    r#type: "MarkerError".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 9,
            happened_at: OffsetDateTime::from_unix_timestamp(2000).unwrap(),
            kind: HistoryEventKind::MarkerRecorded {
                workflow_task_completed_event_id: 4,
                marker_name: "test-marker".to_string(),
                details: Default::default(),
                failure: Some(make_failure_payload(&failure)),
                header: None,
            },
        };
        let proto = history_event_to_proto(&event);
        match proto.attributes.unwrap() {
            Attributes::MarkerRecordedEventAttributes(attrs) => {
                let f = attrs.failure.unwrap();
                assert_eq!(f.message, "marker failure");
                assert!(f.failure_info.is_some());
            }
            other => panic!("unexpected attributes: {other:?}"),
        }
    }

    #[test]
    fn nexus_failure_depth_fits_a_workflow_task_returned_with_history() {
        let mut failure = proto_failure::Failure {
            message: "leaf".into(),
            failure_info: Some(proto_failure::failure::FailureInfo::ApplicationFailureInfo(
                proto_failure::ApplicationFailureInfo {
                    details: Some(proto_common::Payloads {
                        payloads: vec![proto_common::Payload {
                            external_payloads: vec![
                                proto_common::payload::ExternalPayloadDetails { size_bytes: 3 },
                            ],
                            ..Default::default()
                        }],
                    }),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        // The deepest reply contains both generated wrappers and the
        // handler's chain (temporal/api/workflowservice/v1/request_response.proto:343,470).
        for _ in 1..(90 + 2) {
            failure = proto_failure::Failure {
                cause: Some(Box::new(failure)),
                ..Default::default()
            };
        }
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 5,
            happened_at: OffsetDateTime::UNIX_EPOCH,
            kind: HistoryEventKind::NexusOperationFailed {
                operation_id: "op".into(),
                scheduled_event_id: 4,
                failure: make_failure_payload(&failure),
            },
        };
        let response = RespondWorkflowTaskCompletedResponse {
            workflow_task: Some(PollWorkflowTaskQueueResponse {
                history: Some(history::History {
                    events: vec![history_event_to_proto(&event)],
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let decoded =
            RespondWorkflowTaskCompletedResponse::decode(response.encode_to_vec().as_slice())
                .unwrap();
        let history = decoded.workflow_task.unwrap().history.unwrap();
        let Some(Attributes::NexusOperationFailedEventAttributes(attrs)) =
            &history.events[0].attributes
        else {
            panic!()
        };
        assert_eq!(attrs.failure.as_ref(), Some(&failure));
    }

    #[test]
    fn golden_corrupted_payload_produces_fallback_failure() {
        let corrupted = Payload {
            data: b"not valid proto bytes".to_vec(),
            metadata: Default::default(),
            external_payloads: Vec::new(),
        };
        let decoded = payload_to_failure(&corrupted);
        assert_eq!(decoded.message, "not valid proto bytes");
        assert!(decoded.failure_info.is_none());
    }

    fn arb_wire_payload() -> impl Strategy<Value = proto_common::Payload> {
        (
            proptest::collection::vec(any::<u8>(), 0..8),
            proptest::collection::btree_map(
                "[a-zA-Z]{1,8}",
                proptest::collection::vec(any::<u8>(), 0..8),
                0..4,
            ),
            proptest::collection::vec(0i64..1_000, 0..2),
        )
            .prop_map(|(data, metadata, sizes)| proto_common::Payload {
                data,
                metadata,
                external_payloads: sizes
                    .into_iter()
                    .map(|size_bytes| proto_common::payload::ExternalPayloadDetails { size_bytes })
                    .collect(),
            })
    }

    proptest! {
        // A payload comes back from recorded history as it was sent, with
        // every metadata value byte for byte, UTF-8 or not.
        #[test]
        fn payload_metadata_round_trips_through_recorded_history(
            input in proptest::collection::vec(arb_wire_payload(), 0..3),
            header in proptest::collection::btree_map("[a-z]{1,6}", arb_wire_payload(), 0..3),
        ) {
            let input = proto_common::Payloads { payloads: input };
            let header = proto_common::Header { fields: header };
            let event = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 5,
                happened_at: OffsetDateTime::UNIX_EPOCH,
                kind: HistoryEventKind::WorkflowExecutionSignaled {
                    signal_name: "signal".into(),
                    input: payloads_to_domain(&input),
                    header: Some(headers_to_domain(&header)),
                    links: Vec::new(),
                    request_id: "request".into(),
                    identity: None,
                },
            };
            let run_key = RunKey(Uuid::from_u128(1));
            let stored = tokeira_storage::codec::encode_history_events(&[event]).unwrap();
            let recorded = tokeira_storage::codec::decode_history_events(run_key, &stored).unwrap();
            let mut history =
                tokeira_proto::history::History::decode(serialize_history(&recorded).as_slice())
                    .unwrap();
            let Some(Attributes::WorkflowExecutionSignaledEventAttributes(attributes)) =
                history.events.remove(0).attributes
            else {
                panic!("expected WorkflowExecutionSignaled attributes");
            };
            prop_assert_eq!(attributes.input, Some(input));
            prop_assert_eq!(attributes.header, Some(header));
        }
    }

    fn arb_namespace_id() -> impl Strategy<Value = NamespaceId> {
        any::<u128>().prop_map(|v| NamespaceId(Uuid::from_u128(v)))
    }

    fn arb_workflow_id() -> impl Strategy<Value = WorkflowId> {
        "[a-z]{1,10}".prop_map(WorkflowId)
    }

    fn arb_opt_failure_payload() -> impl Strategy<Value = Option<Payload>> {
        proptest::option::of(arb_failure_payload())
    }

    fn arb_opt_payloads() -> impl Strategy<Value = Option<Payloads>> {
        proptest::option::of(arb_payloads())
    }

    // With no time-skipping state there is nothing to propagate to
    // successors or children (service/history/workflow/timeskipping.go:132-200 @ v1.32.0).
    #[test]
    fn history_omits_time_skipping_state() {
        let started = make_started_event(None, None, None, 0, None, None, None);
        for event in [started, child_initiated_event(), options_updated_event()] {
            let proto = history_event_to_proto(&event);
            assert_ne!(
                proto.event_type,
                tokeira_proto::enums::EventType::WorkflowExecutionTimeSkippingTransitioned as i32
            );
            match proto.attributes.unwrap() {
                Attributes::WorkflowExecutionStartedEventAttributes(attrs) => {
                    assert!(attrs.time_skipping_config.is_none());
                    assert!(attrs.time_skipping_state_propagation.is_none());
                }
                Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(attrs) => {
                    assert!(attrs.time_skipping_config.is_none());
                    assert!(attrs.time_skipping_state_propagation.is_none());
                }
                Attributes::WorkflowExecutionOptionsUpdatedEventAttributes(attrs) => {
                    assert!(attrs.time_skipping_config.is_none());
                    assert!(!attrs.time_skipping_config_updated);
                }
                other => panic!("unexpected attributes: {other:?}"),
            }
        }
    }

    #[test]
    fn replay_preserves_nul_in_previously_accepted_history() {
        let mut event = make_started_event(None, None, None, 0, None, None, None);
        let HistoryEventKind::WorkflowExecutionStarted {
            search_attributes,
            workflow_type,
            ..
        } = &mut event.kind
        else {
            unreachable!()
        };
        workflow_type.0 = "old\0type".into();
        let value = tokeira_types::SearchAttrValue::KeywordList(vec!["a\0b".into()]);
        search_attributes.0.insert("Tags".into(), value.clone());
        let run_key = RunKey::new();
        let stored = tokeira_storage::codec::encode_history_events(&[event]).unwrap();
        let recorded = tokeira_storage::codec::decode_history_events(run_key, &stored).unwrap();
        let state = BasicKernel
            .replay_history_prefix(
                ReplayContext {
                    run_key,
                    namespace_id: NamespaceId::new(),
                    workflow_id: WorkflowId("workflow".into()),
                    run_id: RunId::new(),
                    deployment: None,
                    build_id: None,
                    parent_run_key: None,
                    parent_workflow_id: None,
                    first_run_started_at: None,
                },
                &recorded,
            )
            .unwrap();
        assert_eq!(state.workflow_type.0, "old\0type");
        assert_eq!(state.search_attributes.0["Tags"], value);
    }

    fn make_started_event(
        parent_workflow_id: Option<WorkflowId>,
        parent_run_id: Option<RunId>,
        parent_namespace_id: Option<NamespaceId>,
        parent_initiated_event_id: i64,
        original_execution_run_id: Option<RunId>,
        continued_failure: Option<Payload>,
        last_completion_result: Option<Payloads>,
    ) -> HistoryEvent {
        HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 1,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowExecutionStarted {
                initiator: None,
                workflow_type: WorkflowType("W".to_string()),
                task_queue: TaskQueueName("q".to_string()),
                input: Payloads::default(),
                header: None,
                workflow_start_delay: None,
                completion_callbacks: Vec::new(),
                user_metadata: None,
                links: Vec::new(),
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                request_id: "r".to_string(),
                identity: "client".to_string(),
                continued_execution_run_id: None,
                first_execution_run_id: None,
                retry_policy: None,
                attempt: 1,
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: time::Duration::seconds(10),
                parent_workflow_id,
                parent_run_id,
                parent_namespace_id,
                parent_namespace_name: None,
                parent_initiated_event_id,
                root_workflow_id: None,
                root_run_id: None,
                original_execution_run_id,
                continued_failure,
                last_completion_result,
                cron_schedule: None,
                versioning_info: None,
                worker_deployment_name: None,
                priority: None,
            },
        }
    }

    // ── 7.1: WorkflowExecutionStarted parent metadata serialization (Property 1, 2) ──
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Property 1: when parent fields are present, proto reflects them
        #[test]
        fn prop_started_parent_metadata_present(
            wid in arb_workflow_id(),
            rid in arb_run_id(),
            nsid in arb_namespace_id(),
            initiated_eid in 1i64..1000,
        ) {
            let event = make_started_event(
                Some(wid.clone()), Some(rid), Some(nsid), initiated_eid,
                None, None, None,
            );
            let proto = history_event_to_proto(&event);
            match proto.attributes.unwrap() {
                Attributes::WorkflowExecutionStartedEventAttributes(attrs) => {
                    let exec = attrs.parent_workflow_execution.as_ref().unwrap();
                    prop_assert_eq!(&exec.workflow_id, &wid.0);
                    prop_assert_eq!(&exec.run_id, &rid.0.to_string());
                    prop_assert_eq!(
                        &attrs.parent_workflow_namespace_id,
                        &nsid.0.to_string()
                    );
                    prop_assert_eq!(attrs.parent_initiated_event_id, initiated_eid);
                }
                other => panic!("unexpected attributes: {other:?}"),
            }
        }

        // Property 2: when parent_workflow_id is None, proto has no parent
        #[test]
        fn prop_started_parent_metadata_absent(
            orig_rid in arb_opt_run_id(),
        ) {
            let event = make_started_event(
                None, None, None, 0,
                orig_rid, None, None,
            );
            let proto = history_event_to_proto(&event);
            match proto.attributes.unwrap() {
                Attributes::WorkflowExecutionStartedEventAttributes(attrs) => {
                    prop_assert!(attrs.parent_workflow_execution.is_none());
                    prop_assert!(attrs.parent_workflow_namespace_id.is_empty());
                    prop_assert_eq!(attrs.parent_initiated_event_id, 0);
                }
                other => panic!("unexpected attributes: {other:?}"),
            }
        }
    }

    // ── 7.2: WorkflowExecutionStarted chain fields serialization (Property 3, 4, 5) ──
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_started_chain_fields_serialization(
            orig_rid in arb_opt_run_id(),
            cont_failure in arb_opt_failure_payload(),
            last_result in arb_opt_payloads(),
        ) {
            let event = make_started_event(
                None, None, None, 0,
                orig_rid, cont_failure.clone(), last_result.clone(),
            );
            let proto = history_event_to_proto(&event);
            match proto.attributes.unwrap() {
                Attributes::WorkflowExecutionStartedEventAttributes(attrs) => {
                    if let Some(ref rid) = orig_rid {
                        prop_assert_eq!(
                            &attrs.original_execution_run_id,
                            &rid.0.to_string()
                        );
                    } else {
                        prop_assert!(attrs.original_execution_run_id.is_empty());
                    }
                    prop_assert_eq!(
                        attrs.continued_failure.is_some(),
                        cont_failure.is_some()
                    );
                    prop_assert_eq!(
                        attrs.last_completion_result.is_some(),
                        last_result.is_some()
                    );
                }
                other => panic!("unexpected attributes: {other:?}"),
            }
        }
    }

    fn continued_event(failure: Option<Payload>, last_result: Option<Payloads>) -> HistoryEvent {
        HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 1,
            happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
            kind: HistoryEventKind::WorkflowExecutionContinuedAsNew {
                inherit_build_id: false,
                workflow_task_completed_event_id: 4,
                new_run_id: RunId(Uuid::from_u128(42)),
                workflow_type: WorkflowType("W".to_string()),
                task_queue: TaskQueueName("q".to_string()),
                input: Payloads::default(),
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: time::Duration::seconds(10),
                retry_policy: None,
                initiator: ContinueAsNewInitiator::Workflow,
                failure,
                last_completion_result: last_result,
                backoff_start_interval: None,
                cron_schedule: None,
                header: None,
                initial_versioning_behavior: ContinueAsNewVersioningBehavior::Unspecified,
                successor_versioning_info: None,
            },
        }
    }

    mod workflow_timeouts;

    // ── 7.3: WorkflowExecutionContinuedAsNew enriched fields serialization (Property 6) ──
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_continued_as_new_enriched_fields(
            failure in arb_opt_failure_payload(),
            last_result in arb_opt_payloads(),
        ) {
            let event = continued_event(failure.clone(), last_result.clone());
            let proto = history_event_to_proto(&event);
            match proto.attributes.unwrap() {
                Attributes::WorkflowExecutionContinuedAsNewEventAttributes(attrs) => {
                    // Workflow variant maps to proto value 1
                    prop_assert!(attrs.initiator != 0,
                        "initiator should be non-zero for Workflow variant");
                    prop_assert_eq!(
                        attrs.failure.is_some(),
                        failure.is_some()
                    );
                    prop_assert_eq!(
                        attrs.last_completion_result.is_some(),
                        last_result.is_some()
                    );
                }
                other => panic!("unexpected attributes: {other:?}"),
            }
        }
    }

    // ── 7.4: Signal/cancel-external control field serialization (Property 7) ──
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: v132-child-workflow-ids, Property 5
        // Each external initiation carries its own restriction and control on the wire.
        #[test]
        fn prop_signal_external_control_field(
            child_only in any::<bool>(),
            control in "[a-z0-9]{0,20}",
            wid in arb_workflow_id(),
            rid in arb_opt_run_id(),
        ) {
            let event = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 1,
                happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
                kind: if child_only { HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly {
                    workflow_task_completed_event_id: 4,
                    namespace_id: NamespaceId(uuid::Uuid::nil()),
                    namespace: None,
                    target_workflow_id: wid,
                    target_run_id: rid,
                    signal_name: "sig".to_string(),
                    input: Payloads::default(),
                    header: None,
                    control: control.clone(),
                } } else { HistoryEventKind::SignalExternalWorkflowExecutionInitiated {
                    workflow_task_completed_event_id: 4,
                    namespace_id: NamespaceId(uuid::Uuid::nil()),
                    namespace: None,
                    target_workflow_id: wid,
                    target_run_id: rid,
                    signal_name: "sig".to_string(),
                    input: Payloads::default(),
                    header: None,
                    control: control.clone(),
                } },
            };
            let proto = history_event_to_proto(&event);
            match proto.attributes.unwrap() {
                Attributes::SignalExternalWorkflowExecutionInitiatedEventAttributes(
                    attrs,
                ) => {
                    prop_assert_eq!(&attrs.control, &control);
                    prop_assert_eq!(attrs.child_workflow_only, child_only);
                }
                other => panic!("unexpected attributes: {other:?}"),
            }
        }

        // Feature: outbound-dispatch-recovery, Property 11: Child results resolve the correct initiation
        #[test]
        fn terminal_child_wire_history_retains_final_run(seed in any::<u128>(), timed_out in any::<bool>()) {
            let child_run_id = Some(RunId(uuid::Uuid::from_u128(seed)));
            let kind = if timed_out {
                HistoryEventKind::ChildWorkflowExecutionTimedOutV2 {
                    child_workflow_id: WorkflowId("child".into()), namespace_id: NamespaceId(uuid::Uuid::nil()),
                    namespace: Some("child-ns".into()), child_run_id, workflow_type: WorkflowType("child-type".into()),
                    retry_state: tokeira_kernel::RetryState::MaximumAttemptsReached,
                    initiated_event_id: 4, started_event_id: 6,
                }
            } else {
                HistoryEventKind::ChildWorkflowExecutionTerminatedV2 {
                    child_workflow_id: WorkflowId("child".into()), namespace_id: NamespaceId(uuid::Uuid::nil()),
                    namespace: Some("child-ns".into()), child_run_id, workflow_type: WorkflowType("child-type".into()),
                    initiated_event_id: 4, started_event_id: 6,
                }
            };
            let wire = history_event_to_proto(&HistoryEvent { event_group_markers: Vec::new(), user_metadata: None, event_id: 7, happened_at: OffsetDateTime::UNIX_EPOCH, kind });
            let execution = match wire.attributes.unwrap() {
                Attributes::ChildWorkflowExecutionTerminatedEventAttributes(attributes) => attributes.workflow_execution.unwrap(),
                Attributes::ChildWorkflowExecutionTimedOutEventAttributes(attributes) => {
                    prop_assert_eq!(attributes.retry_state, 4); attributes.workflow_execution.unwrap()
                }
                other => panic!("unexpected child terminal history: {other:?}"),
            };
            prop_assert_eq!(execution.workflow_id, "child");
            prop_assert_eq!(execution.run_id, uuid::Uuid::from_u128(seed).to_string());
        }

        // Feature: outbound-dispatch-recovery, Property 7: External delivery records only definitive outcomes.
        #[test]
        fn recovered_external_resolution_preserves_wire_metadata(
            control in "[a-z0-9]{0,64}", completion in 1i64..1000, kind in 0u8..3,
        ) {
            let metadata = tokeira_kernel::ExternalResolutionMetadata {
                workflow_task_completed_event_id: completion, control: control.clone(),
            };
            let namespace_id = NamespaceId(uuid::Uuid::from_u128(21));
            let target_workflow_id = WorkflowId("external".into());
            let target_run_id = Some(RunId(uuid::Uuid::from_u128(22)));
            let kind = match kind {
                0 => HistoryEventKind::ExternalWorkflowExecutionSignaledV2 { initiated_event_id: 7,
                    namespace_id, namespace: Some("destination".into()), target_workflow_id, target_run_id, metadata },
                1 => HistoryEventKind::SignalExternalWorkflowExecutionFailedV2 { initiated_event_id: 7,
                    namespace_id, namespace: Some("destination".into()), target_workflow_id, target_run_id, metadata,
                    cause: "SIGNAL_COUNT_LIMIT_EXCEEDED".into() },
                _ => HistoryEventKind::RequestCancelExternalWorkflowExecutionFailedV2 { initiated_event_id: 7,
                    namespace_id, namespace: Some("destination".into()), target_workflow_id, target_run_id, metadata,
                    cause: "NAMESPACE_NOT_FOUND".into() },
            };
            let event = HistoryEvent { event_group_markers: Vec::new(), user_metadata: None, event_id: 8, happened_at: OffsetDateTime::UNIX_EPOCH, kind };
            let wire = history_event_to_proto(&event);
            match wire.attributes.unwrap() {
                Attributes::ExternalWorkflowExecutionSignaledEventAttributes(attributes) => {
                    prop_assert_eq!(attributes.control, control);
                    prop_assert_eq!(attributes.initiated_event_id, 7);
                },
                Attributes::SignalExternalWorkflowExecutionFailedEventAttributes(attributes) => {
                    prop_assert_eq!(attributes.control, control);
                    prop_assert_eq!(attributes.workflow_task_completed_event_id, completion);
                    prop_assert_eq!(attributes.initiated_event_id, 7);
                    prop_assert_eq!(attributes.cause, 3);
                },
                Attributes::RequestCancelExternalWorkflowExecutionFailedEventAttributes(attributes) => {
                    prop_assert_eq!(attributes.control, control);
                    prop_assert_eq!(attributes.workflow_task_completed_event_id, completion);
                    prop_assert_eq!(attributes.initiated_event_id, 7);
                    prop_assert_eq!(attributes.cause, 2);
                },
                other => panic!("unexpected wire history: {other:?}"),
            }
        }

        // Feature: v132-child-workflow-ids, Property 5
        // Each external initiation carries its own restriction and control on the wire.
        #[test]
        fn prop_cancel_external_control_field(
            child_only in any::<bool>(),
            reason in prop_oneof![Just(String::new()), "cancel [a-z]{0,20} ✓"],
            control in "[a-z0-9]{0,20}",
            wid in arb_workflow_id(),
            rid in arb_opt_run_id(),
        ) {
            let event = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 1,
                happened_at: OffsetDateTime::from_unix_timestamp(1000).unwrap(),
                kind: if !reason.is_empty() { HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
                    workflow_task_completed_event_id: 4,
                    namespace_id: NamespaceId(uuid::Uuid::nil()),
                    namespace: None,
                    target_workflow_id: wid,
                    target_run_id: rid,
                    control: control.clone(),
                    child_workflow_only: child_only,
                    reason: reason.clone(),
                } } else if child_only { HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
                    workflow_task_completed_event_id: 4,
                    namespace_id: NamespaceId(uuid::Uuid::nil()),
                    namespace: None,
                    target_workflow_id: wid,
                    target_run_id: rid,
                    control: control.clone(),
                } } else { HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated {
                    workflow_task_completed_event_id: 4,
                    namespace_id: NamespaceId(uuid::Uuid::nil()),
                    namespace: None,
                    target_workflow_id: wid,
                    target_run_id: rid,
                    control: control.clone(),
                } },
            };
            let proto = history_event_to_proto(&event);
            match proto.attributes.unwrap() {
                Attributes::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes(
                    attrs,
                ) => {
                    prop_assert_eq!(&attrs.reason, &reason);
                    prop_assert_eq!(&attrs.control, &control);
                    prop_assert_eq!(attrs.child_workflow_only, child_only);
                }
                other => panic!("unexpected attributes: {other:?}"),
            }
        }
    }

    // ── 7.5: ActivityTaskScheduled timeout completeness (Property 8) ──
    // The existing `prop_history_serialization_round_trip` generates
    // `ActivityTaskScheduled` events via `arb_history_event_kind` which
    // already produces all four timeout fields (schedule_to_close,
    // schedule_to_start, start_to_close, heartbeat) through
    // `arb_opt_duration()`. The round-trip test encodes and decodes the
    // proto, asserting full attribute equality. This covers Property 8.
    //
    // The following test adds an explicit assertion that all four timeout
    // fields survive serialization.
    #[test]
    fn history_serializer_emits_durable_principal_field_303() {
        // Feature: authorization-foundation, Property 5: the public history
        // projection reproduces the stored principal exactly, including a
        // half-empty authenticated identity (Requirements 7.3, 7.5).
        let event = HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 1,
            happened_at: OffsetDateTime::UNIX_EPOCH,
            kind: HistoryEventKind::WorkflowTaskScheduled {
                logical_seq: LogicalTaskSeq(1),
                task_queue: TaskQueueName("queue".into()),
                workflow_task_timeout: time::Duration::seconds(10),
                attempt: 1,
            },
        };
        let principal = EventPrincipal {
            principal_type: "jwt".into(),
            name: String::new(),
        };

        let proto = history_event_to_proto_with_principal(&event, Some(&principal));

        assert_eq!(
            proto.principal,
            Some(proto_common::Principal {
                r#type: "jwt".into(),
                name: String::new(),
            })
        );
        assert_eq!(history_event_to_proto(&event).principal, None);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn prop_activity_scheduled_timeout_completeness(
            s2c in arb_opt_duration(),
            s2s in arb_opt_duration(),
            stc in arb_opt_duration(),
            hb in arb_opt_duration(),
        ) {
            let event = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 5,
                happened_at: OffsetDateTime::from_unix_timestamp(2000).unwrap(),
                kind: HistoryEventKind::ActivityTaskScheduled {
                    use_workflow_build_id: false,
                    workflow_task_completed_event_id: 4,
                    activity_id: "act-1".to_string(),
                    activity_type: "at".to_string(),
                    task_queue: TaskQueueName("q".to_string()),
                    input: Payloads::default(),
                    header: None,
                    retry_policy: None,
                    schedule_to_close_timeout: s2c,
                    schedule_to_start_timeout: s2s,
                    start_to_close_timeout: stc,
                    heartbeat_timeout: hb,
                    priority: None,
                },
            };
            let proto = history_event_to_proto(&event);
            match proto.attributes.unwrap() {
                Attributes::ActivityTaskScheduledEventAttributes(attrs) => {
                    prop_assert_eq!(
                        attrs.schedule_to_close_timeout.is_some(),
                        s2c.is_some()
                    );
                    prop_assert_eq!(
                        attrs.schedule_to_start_timeout.is_some(),
                        s2s.is_some()
                    );
                    prop_assert_eq!(
                        attrs.start_to_close_timeout.is_some(),
                        stc.is_some()
                    );
                    prop_assert_eq!(
                        attrs.heartbeat_timeout.is_some(),
                        hb.is_some()
                    );
                }
                other => panic!("unexpected attributes: {other:?}"),
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        // Feature: worker-deployments, Property 24: versioning history and replay round-trip
        #[test]
        fn versioning_history_and_replay_round_trip(
            inheritance_case in 0u8..3,
            override_case in 0u8..3,
            initial_behavior in arb_continue_as_new_versioning_behavior(),
            last_notified in arb_version_target_lineage(),
            declined in arb_version_target_lineage(),
            notification_enabled in any::<bool>(),
            notification_target_is_versioned in any::<bool>(),
        ) {
            let happened_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
            let inherited_version = WorkerDeploymentVersionRef {
                deployment_name: "deployment".into(),
                build_id: "inherited".into(),
            };
            let routing_target = notification_target_is_versioned.then(|| {
                WorkerDeploymentVersionRef {
                    deployment_name: "deployment".into(),
                    build_id: "target".into(),
                }
            });
            let versioning_override = match override_case {
                0 => None,
                1 => Some(VersioningOverride::Pinned {
                    version: WorkerDeploymentVersionRef {
                        deployment_name: "deployment".into(),
                        build_id: "override".into(),
                    },
                }),
                _ => Some(VersioningOverride::AutoUpgrade),
            };
            let (behavior, deployment_version, revision_number) = match inheritance_case {
                0 => (VersioningBehavior::Unspecified, None, 0),
                1 => (VersioningBehavior::Pinned, Some(inherited_version), 17),
                _ => (VersioningBehavior::AutoUpgrade, Some(inherited_version), 17),
            };
            let versioning_info = WorkflowVersioningInfo {
                behavior,
                deployment_version,
                versioning_override,
                revision_number,
                continue_as_new_initial_versioning_behavior: initial_behavior,
                last_notified_target_version: last_notified,
                declined_revision: if declined.is_some() { 12 } else { 0 },
                declined_target_version_upgrade: declined.clone(),
                ..WorkflowVersioningInfo::default()
            };
            let start_event = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 1,
                happened_at,
                kind: HistoryEventKind::WorkflowExecutionStarted {
                    workflow_type: WorkflowType("workflow".into()),
                    task_queue: TaskQueueName("queue".into()),
                    input: Payloads::default(),
                    header: None,
                    memo: Memo::default(),
                    search_attributes: SearchAttributes::default(),
                    request_id: "start".into(),
                    identity: "client".into(),
                    continued_execution_run_id: Some(RunId::new()),
                    first_execution_run_id: None,
                    retry_policy: None,
                    initiator: None,
                    attempt: 1,
                    workflow_execution_timeout: None,
                    workflow_run_timeout: None,
                    workflow_task_timeout: time::Duration::seconds(10),
                    parent_workflow_id: None,
                    parent_run_id: None,
                    parent_namespace_id: None,
                    parent_namespace_name: None,
                    parent_initiated_event_id: 0,
                    root_workflow_id: None,
                    root_run_id: None,
                    original_execution_run_id: None,
                    continued_failure: None,
                    last_completion_result: None,
                    cron_schedule: None,
                    workflow_start_delay: None,
                    completion_callbacks: Vec::new(),
                    user_metadata: None,
                    links: Vec::new(),
                    priority: None,
                    versioning_info: Some(versioning_info),
                    worker_deployment_name: None,
                },
            };
            let scheduled_event = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 2,
                happened_at,
                kind: HistoryEventKind::WorkflowTaskScheduled {
                    logical_seq: LogicalTaskSeq(1),
                    task_queue: TaskQueueName("queue".into()),
                    workflow_task_timeout: time::Duration::seconds(10),
                    attempt: 1,
                },
            };
            let replay_context = ReplayContext {
                run_key: RunKey::new(),
                namespace_id: NamespaceId::new(),
                workflow_id: WorkflowId("workflow-id".into()),
                run_id: RunId::new(),
                deployment: None,
                build_id: None,
                parent_run_key: None,
                parent_workflow_id: None,
                first_run_started_at: None,
            };
            let kernel = BasicKernel;
            let prefix = vec![start_event.clone(), scheduled_event.clone()];
            let before_start = kernel
                .replay_history_prefix(replay_context.clone(), &prefix)
                .unwrap();
            prop_assert_eq!(
                before_start.versioning_info.as_ref().and_then(|info| info.declined_target_version_upgrade.as_ref()),
                declined.as_ref().filter(|_| inheritance_case == 1)
            );
            let started = kernel
                .apply(
                    tokeira_kernel::LoadedRun::Existing(before_start),
                    Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                        worker_version: None,
                        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                        logical_seq: LogicalTaskSeq(1),
                        worker_identity: WorkerIdentity("worker".into()),
                        request_id: "wft-start".into(),
                        history_size_bytes: 0,
                        deployment_transition: None,
                        deployment_transition_revision_number: None,
                        target_version_changed_enabled: notification_enabled,
                        target_revision_number: 13,
                        target_deployment_version: routing_target,
                        polled_task_queue: TaskQueueName("queue".into()),
                        now: happened_at,
                    }),
                )
                .unwrap();
            let mut internal_history = prefix;
            internal_history.extend(started.history_events.clone());
            let encoded = serde_json::to_vec(&internal_history).unwrap();
            let decoded: Vec<HistoryEvent> = serde_json::from_slice(&encoded).unwrap();
            let replayed = kernel
                .replay_history_prefix(replay_context, &decoded)
                .unwrap();
            prop_assert_eq!(
                &replayed.versioning_info,
                &started.next_state.versioning_info
            );
            prop_assert_eq!(
                &replayed.pending_workflow_task,
                &started.next_state.pending_workflow_task
            );
            prop_assert_eq!(replayed.last_event_id, started.next_state.last_event_id);

            let start_proto = history_event_to_proto(&start_event);
            let Attributes::WorkflowExecutionStartedEventAttributes(start_attrs) =
                start_proto.attributes.unwrap()
            else {
                prop_assert!(false, "expected WorkflowExecutionStarted attributes");
                return Ok(());
            };
            prop_assert!(!(start_attrs.inherited_pinned_version.is_some()
                && start_attrs.inherited_auto_upgrade_info.is_some()));
            prop_assert_eq!(
                start_attrs.inherited_pinned_version.is_some(),
                inheritance_case == 1
            );
            prop_assert_eq!(
                start_attrs.inherited_auto_upgrade_info.is_some(),
                inheritance_case == 2
            );
            prop_assert_eq!(start_attrs.versioning_override.is_some(), override_case != 0);
            prop_assert_eq!(start_attrs.declined_target_version_upgrade.as_ref().map(|d| d.revision_number), declined.as_ref().map(|_| 12));
            prop_assert_eq!(start_attrs.declined_target_version_upgrade.and_then(|d| d.deployment_version),
                match declined {
                    Some(VersionTarget::Deployment(version)) => Some(deployment_version_to_proto(&version)),
                    _ => None,
                });

            let wft_proto = history_event_to_proto(&started.history_events[0]);
            let Attributes::WorkflowTaskStartedEventAttributes(wft_attrs) =
                wft_proto.attributes.unwrap()
            else {
                prop_assert!(false, "expected WorkflowTaskStarted attributes");
                return Ok(());
            };
            let HistoryEventKind::WorkflowTaskStarted {
                target_worker_deployment_version_changed,
                ..
            } = &started.history_events[0].kind else {
                prop_assert!(false, "kernel must author WorkflowTaskStarted");
                return Ok(());
            };
            prop_assert_eq!(
                wft_attrs.target_worker_deployment_version_changed,
                *target_worker_deployment_version_changed
            );

            let continued = HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 4,
                happened_at,
                kind: HistoryEventKind::WorkflowExecutionContinuedAsNew {
                    inherit_build_id: false,
                    workflow_task_completed_event_id: 3,
                    new_run_id: RunId::new(),
                    workflow_type: WorkflowType("workflow".into()),
                    task_queue: TaskQueueName("queue".into()),
                    input: Payloads::default(),
                    memo: Memo::default(),
                    search_attributes: SearchAttributes::default(),
                    workflow_execution_timeout: None,
                    workflow_run_timeout: None,
                    workflow_task_timeout: time::Duration::seconds(10),
                    retry_policy: None,
                    initiator: ContinueAsNewInitiator::Workflow,
                    failure: None,
                    last_completion_result: None,
                    backoff_start_interval: None,
                    cron_schedule: None,
                    header: None,
                    initial_versioning_behavior: initial_behavior,
                    successor_versioning_info: replayed.versioning_info.clone(),
                },
            };
            let continued_proto = history_event_to_proto(&continued);
            let Attributes::WorkflowExecutionContinuedAsNewEventAttributes(continued_attrs) =
                continued_proto.attributes.unwrap()
            else {
                prop_assert!(false, "expected ContinuedAsNew attributes");
                return Ok(());
            };
            prop_assert_eq!(
                continued_attrs.initial_versioning_behavior,
                continue_as_new_versioning_behavior_i32(initial_behavior)
            );
            let continued_round_trip: HistoryEvent = serde_json::from_slice(
                &serde_json::to_vec(&continued).unwrap()
            ).unwrap();
            prop_assert_eq!(continued_round_trip, continued);
        }
    }
}

#[cfg(test)]
#[path = "nil_map_properties.rs"]
mod nil_map_properties;
