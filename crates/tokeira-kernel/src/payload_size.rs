//! Protobuf-encoded sizes of the run's stored memo and search attributes, as
//! Temporal v1.31.0 measures them (`workflow-task-command-limits` criterion
//! 2.12), and of the payloads a buffered event carries (`run-growth-limits`
//! criterion 2.9).
//!
//! The edge measures what a command carries on the proto it received. Only an
//! upsert's merged map and the buffered events need the run's stored values,
//! which the kernel holds as domain types, so this mirrors protobuf's encoding
//! of `temporal.api.common.v1.Payload`, `Payloads`, `Header`, `Memo` and
//! `SearchAttributes` for them.

use std::collections::BTreeMap;

use tokeira_types::{Headers, Memo, Payload, Payloads, SearchAttrValue, SearchAttributes};

use crate::{
    command::{FieldChange, MemoPatch, PayloadSize, SearchAttributesPatch},
    event::HistoryEventKind,
};

/// The length of `value` as a protobuf varint.
fn varint_len(mut value: u64) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

/// A length-delimited field with a one-byte tag (field numbers 1-15). Proto3
/// omits an empty one.
fn len_field(len: usize) -> usize {
    if len == 0 {
        0
    } else {
        1 + varint_len(len as u64) + len
    }
}

/// One entry of a `map<string, V>` field numbered 1-15 whose values are
/// length-delimited: the entry message (key field 1, value field 2) wrapped
/// in the map field.
fn map_entry(key_len: usize, value_len: usize) -> usize {
    let entry = len_field(key_len) + len_field(value_len);
    1 + varint_len(entry as u64) + entry
}

/// A payload's encoded size: its metadata (field 1, `map<string, bytes>`), its
/// data (field 2) and its external payload details (field 3).
pub fn payload_encoded_len(payload: &Payload) -> usize {
    let metadata: usize = payload
        .metadata
        .iter()
        .map(|(key, value)| map_entry(key.len(), value.len()))
        .sum();
    let external: usize = payload
        .external_payloads
        .iter()
        .map(|detail| {
            // `size_bytes` is an int64 (field 1), omitted when zero.
            let fields = if detail.size_bytes == 0 {
                0
            } else {
                1 + varint_len(detail.size_bytes as u64)
            };
            1 + varint_len(fields as u64) + fields
        })
        .sum();
    metadata + len_field(payload.data.len()) + external
}

/// A `Payloads` message's encoded size: each payload in its repeated field 1,
/// written even when empty.
pub fn payloads_encoded_len(payloads: &Payloads) -> usize {
    payloads
        .0
        .iter()
        .map(|payload| {
            let len = payload_encoded_len(payload);
            1 + varint_len(len as u64) + len
        })
        .sum()
}

/// A `Header` message's encoded size: its fields (field 1, `map<string, Payload>`).
pub fn headers_encoded_len(headers: &Headers) -> usize {
    headers
        .0
        .iter()
        .map(|(key, payload)| map_entry(key.len(), payload_encoded_len(payload)))
        .sum()
}

/// A failure's encoded size. The kernel keeps a failure as a payload whose data
/// is the encoded `Failure`, which is what v1.31.0's event holds.
fn failure_len(failure: &Payload) -> usize {
    failure.data.len()
}

/// The size of the payloads a buffered event carries: its input, result,
/// details, failure and header. v1.31.0 sums each buffered event's whole
/// encoded size (`SizeInBytesOfBufferedEvents`, event_store.go:120-129 @
/// v1.31.0). The kernel holds domain events, and their payloads are what make
/// them large, so this errs low by each event's other fields.
///
/// The match is exhaustive, so a new event kind doesn't compile until it is
/// measured here.
pub fn buffered_event_payload_size(kind: &HistoryEventKind) -> usize {
    match kind {
        HistoryEventKind::ExternalWorkflowExecutionSignaledV2 { metadata, .. }
        | HistoryEventKind::SignalExternalWorkflowExecutionFailedV2 { metadata, .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionFailedV2 { metadata, .. } => {
            metadata.control.len()
        }

        HistoryEventKind::WorkflowExecutionSignaled { input, header, .. } => {
            payloads_encoded_len(input) + header.as_ref().map_or(0, headers_encoded_len)
        }
        HistoryEventKind::ActivityTaskStarted { last_failure, .. }
        | HistoryEventKind::ActivityTaskStartedWithVersion { last_failure, .. } => {
            last_failure.as_ref().map_or(0, failure_len)
        }
        HistoryEventKind::ActivityTaskCompleted { result, .. }
        | HistoryEventKind::ChildWorkflowExecutionCompleted { result, .. }
        | HistoryEventKind::NexusOperationCompleted { result, .. } => payloads_encoded_len(result),
        HistoryEventKind::ActivityTaskFailed { failure, .. }
        | HistoryEventKind::ChildWorkflowExecutionFailed { failure, .. }
        | HistoryEventKind::NexusOperationCanceledWithFailure { failure, .. }
        | HistoryEventKind::NexusOperationFailed { failure, .. }
        | HistoryEventKind::NexusOperationCancelRequestFailed { failure, .. }
        | HistoryEventKind::WorkflowExecutionUpdateRejected { failure, .. } => failure_len(failure),
        HistoryEventKind::ActivityTaskTimedOut { failure, .. } => {
            failure.as_ref().map_or(0, failure_len)
        }
        HistoryEventKind::ActivityTaskCanceled { details, .. }
        | HistoryEventKind::ChildWorkflowExecutionCanceled { details, .. } => {
            details.as_ref().map_or(0, payloads_encoded_len)
        }
        HistoryEventKind::ChildWorkflowExecutionStarted { header, .. } => {
            header.as_ref().map_or(0, headers_encoded_len)
        }
        HistoryEventKind::WorkflowExecutionUpdateAdmitted { input, .. } => {
            payloads_encoded_len(input)
        }
        // The request's arguments and header, and its callbacks and links,
        // each as a repeated message field. v1.32.0 counts the whole event,
        // request included (`SizeInBytesOfBufferedEvents`,
        // `event_store.go:150-159 @ v1.32.0`).
        HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 { request, .. } => {
            request.input.as_ref().map_or(0, payloads_encoded_len)
                + request.header.as_ref().map_or(0, headers_encoded_len)
                + request
                    .completion_callbacks
                    .iter()
                    .chain(&request.links)
                    .map(|message| 1 + varint_len(message.len() as u64) + message.len())
                    .sum::<usize>()
        }
        // Buffered kinds that carry no payload.
        HistoryEventKind::TimerFired { .. }
        | HistoryEventKind::WorkflowExecutionCancelRequested { .. }
        | HistoryEventKind::StartChildWorkflowExecutionFailed { .. }
        | HistoryEventKind::ChildWorkflowExecutionTerminated { .. }
        | HistoryEventKind::ChildWorkflowExecutionTerminatedV2 { .. }
        | HistoryEventKind::ChildWorkflowExecutionTimedOut { .. }
        | HistoryEventKind::ChildWorkflowExecutionTimedOutV2 { .. }
        | HistoryEventKind::ExternalWorkflowExecutionSignaled { .. }
        | HistoryEventKind::SignalExternalWorkflowExecutionFailed { .. }
        | HistoryEventKind::ExternalWorkflowExecutionCancelRequested { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionFailed { .. }
        | HistoryEventKind::NexusOperationStarted { .. }
        | HistoryEventKind::NexusOperationCanceled { .. }
        | HistoryEventKind::NexusOperationTimedOut { .. }
        | HistoryEventKind::NexusOperationCancelRequestCompleted { .. }
        | HistoryEventKind::WorkflowExecutionPaused { .. }
        | HistoryEventKind::WorkflowExecutionUnpaused { .. }
        | HistoryEventKind::WorkflowUpdateCallbacksAttached { .. }
        | HistoryEventKind::WorkflowExecutionOptionsUpdated { .. } => 0,
        // Kinds that never buffer.
        HistoryEventKind::WorkflowExecutionStarted { .. }
        | HistoryEventKind::WorkflowExecutionStartedV2 { .. }
        | HistoryEventKind::WorkflowExecutionStartedV3 { .. }
        | HistoryEventKind::WorkflowExecutionCompleted { .. }
        | HistoryEventKind::WorkflowExecutionFailed { .. }
        | HistoryEventKind::WorkflowExecutionTimedOut { .. }
        | HistoryEventKind::WorkflowExecutionTerminated { .. }
        | HistoryEventKind::WorkflowExecutionContinuedAsNew { .. }
        | HistoryEventKind::WorkflowExecutionCanceled { .. }
        | HistoryEventKind::WorkflowTaskScheduled { .. }
        | HistoryEventKind::WorkflowTaskStarted { .. }
        | HistoryEventKind::WorkflowTaskCompleted { .. }
        | HistoryEventKind::WorkflowTaskFailed { .. }
        | HistoryEventKind::WorkflowTaskTimedOut { .. }
        | HistoryEventKind::ActivityTaskScheduled { .. }
        | HistoryEventKind::ActivityTaskCancelRequested { .. }
        | HistoryEventKind::TimerStarted { .. }
        | HistoryEventKind::TimerCanceled { .. }
        | HistoryEventKind::MarkerRecorded { .. }
        | HistoryEventKind::StartChildWorkflowExecutionInitiated { .. }
        | HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 { .. }
        | HistoryEventKind::SignalExternalWorkflowExecutionInitiated { .. }
        | HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedChildOnly { .. }
        | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason { .. }
        | HistoryEventKind::UpsertWorkflowSearchAttributes { .. }
        | HistoryEventKind::WorkflowPropertiesModified { .. }
        | HistoryEventKind::NexusOperationScheduled { .. }
        | HistoryEventKind::NexusOperationCancelRequested { .. }
        | HistoryEventKind::WorkflowExecutionUpdateAccepted { .. }
        | HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 { .. }
        | HistoryEventKind::WorkflowExecutionUpdateCompleted { .. }
        | HistoryEventKind::WorkflowExecutionUpdateCompletedV2 { .. }
        | HistoryEventKind::WorkflowExecutionUpdateCompletedV3 { .. } => 0,
    }
}

/// A memo's encoded size: its fields (field 1, `map<string, Payload>`).
pub fn memo_encoded_len(memo: &Memo) -> usize {
    memo.0
        .iter()
        .map(|(key, payload)| map_entry(key.len(), payload_encoded_len(payload)))
        .sum()
}

/// The payload Tokeira encodes for a stored search attribute value, as
/// `search_attr_value_to_payload` in `tokeira-proto` does, but without the
/// `type` metadata Tokeira adds and an SDK needn't send: the JSON value with
/// `encoding` `json/plain`, so that the merged check can't terminate a run
/// over metadata Tokeira added.
pub fn search_attribute_payload_size(value: &SearchAttrValue) -> PayloadSize {
    let json = match value {
        SearchAttrValue::Keyword(value) | SearchAttrValue::Text(value) => {
            serde_json::json!(value)
        }
        SearchAttrValue::KeywordList(value) => serde_json::json!(value),
        SearchAttrValue::Int(value) => serde_json::json!(value),
        SearchAttrValue::Double(value) => serde_json::json!(value),
        SearchAttrValue::Bool(value) => serde_json::json!(value),
        SearchAttrValue::Datetime(value) => {
            serde_json::json!(tokeira_types::datetime_rfc3339(value))
        }
    };
    let data = serde_json::to_vec(&json).map_or(0, |data| data.len());
    PayloadSize {
        data,
        encoded: map_entry("encoding".len(), "json/plain".len()) + len_field(data),
    }
}

/// The run's search attributes after `patch`, as v1.31.0's `ValidateSize`
/// measures the merged map (`workflow_task_completed_handler.go:1250-1264 @
/// v1.31.0`): each value's data length by key, and the map's encoded size.
/// A field the patch sets is measured as the edge measured it in `set_fields`,
/// or from its value when the edge didn't measure it.
pub fn merged_search_attribute_sizes(
    stored: &SearchAttributes,
    patch: &SearchAttributesPatch,
    set_fields: &BTreeMap<String, PayloadSize>,
) -> (BTreeMap<String, usize>, usize) {
    let mut merged: BTreeMap<&str, PayloadSize> = stored
        .0
        .iter()
        .map(|(key, value)| (key.as_str(), search_attribute_payload_size(value)))
        .collect();
    for (key, change) in &patch.0 {
        match change {
            FieldChange::Unchanged => {}
            FieldChange::Set(value) => {
                let size = set_fields
                    .get(key)
                    .copied()
                    .unwrap_or_else(|| search_attribute_payload_size(value));
                merged.insert(key.as_str(), size);
            }
            FieldChange::Clear => {
                merged.remove(key.as_str());
            }
        }
    }
    let total = merged
        .iter()
        .map(|(key, size)| map_entry(key.len(), size.encoded))
        .sum();
    let values = merged
        .into_iter()
        .map(|(key, size)| (key.to_owned(), size.data))
        .collect();
    (values, total)
}

/// The run's memo after `patch`, measured as v1.31.0 measures the merged memo
/// (`workflow_task_completed_handler.go:1301-1311 @ v1.31.0`). A field the
/// patch sets is measured as the edge measured it in `set_fields`, or from its
/// payload when the edge didn't measure it.
pub fn merged_memo_encoded_len(
    stored: &Memo,
    patch: &MemoPatch,
    set_fields: &BTreeMap<String, PayloadSize>,
) -> usize {
    let mut merged: BTreeMap<&str, usize> = stored
        .0
        .iter()
        .map(|(key, payload)| (key.as_str(), payload_encoded_len(payload)))
        .collect();
    for (key, change) in &patch.0 {
        match change {
            FieldChange::Unchanged => {}
            FieldChange::Set(payload) => {
                let encoded = set_fields
                    .get(key)
                    .map_or_else(|| payload_encoded_len(payload), |size| size.encoded);
                merged.insert(key.as_str(), encoded);
            }
            FieldChange::Clear => {
                merged.remove(key.as_str());
            }
        }
    }
    merged
        .into_iter()
        .map(|(key, encoded)| map_entry(key.len(), encoded))
        .sum()
}

/// The length of Go's `json.Marshal` of `versions`, which v1.31.0 measures the
/// `TemporalUsedWorkerDeploymentVersions` list by against the search-attribute
/// value limit (`saveUsedDeploymentVersions`, `mutable_state_impl.go:3696-3722 @
/// v1.31.0`; `used-deployment-versions` criterion 2.3).
pub fn used_deployment_versions_len(versions: &[String]) -> usize {
    if versions.is_empty() {
        return "[]".len();
    }
    // The brackets, each entry's quotes, and a comma between entries.
    1 + 3 * versions.len()
        + versions
            .iter()
            .map(|version| go_json_escaped_len(version))
            .sum::<usize>()
}

/// A string's length between the quotes of Go's JSON. Go escapes `<`, `>`, `&`,
/// U+2028 and U+2029, which JSON allows bare, and has had short escapes for `\b`
/// and `\f` since Go 1.22 (`encoding/json`'s `appendString`; v1.31.0 builds with
/// Go 1.26.2).
fn go_json_escaped_len(value: &str) -> usize {
    value
        .chars()
        .map(|ch| match ch {
            '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
            '<' | '>' | '&' | '\u{0}'..='\u{1f}' => "\\u003c".len(),
            '\u{2028}' | '\u{2029}' => "\\u2028".len(),
            ch => ch.len_utf8(),
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varints_grow_every_seven_bits() {
        assert_eq!(varint_len(0), 1);
        assert_eq!(varint_len(127), 1);
        assert_eq!(varint_len(128), 2);
        assert_eq!(varint_len(16_383), 2);
        assert_eq!(varint_len(16_384), 3);
        assert_eq!(varint_len(u64::MAX), 10);
    }

    // A buffered admitted event counts its request's arguments, header,
    // callbacks and links, and accepted and completed events, which never
    // buffer, count nothing (`event_store.go:150-159, 297-341 @ v1.32.0`).
    #[test]
    fn update_events_count_the_admitted_request() {
        let input = Payloads(vec![Payload::new(vec![7; 10])]);
        let header = Headers([("key".to_string(), Payload::new(vec![7; 5]))].into());
        let bare = crate::event::AdmittedUpdateRequest::new("update", "handler", input.clone());
        let admitted = |request| HistoryEventKind::WorkflowExecutionUpdateAdmittedV2 {
            request,
            origin: crate::event::UpdateAdmittedOrigin::Reapply,
        };
        let args = payloads_encoded_len(&input);
        assert_eq!(buffered_event_payload_size(&admitted(bare.clone())), args);
        let whole = crate::event::AdmittedUpdateRequest {
            header: Some(header.clone()),
            completion_callbacks: vec![vec![0; 3], vec![0; 200]],
            links: vec![Vec::new()],
            ..bare
        };
        assert_eq!(
            buffered_event_payload_size(&admitted(whole.clone())),
            args + headers_encoded_len(&header) + (2 + 3) + (3 + 200) + 2
        );
        assert_eq!(
            buffered_event_payload_size(&HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 {
                update_id: "update".into(),
                update_name: "handler".into(),
                accepted_request_sequencing_event_id: 1,
                accepted_request: Some(whole),
            }),
            0
        );
        assert_eq!(
            buffered_event_payload_size(&HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                update_id: "update".into(),
                identity: "worker".into(),
                update_name: "handler".into(),
                accepted_event_id: 1,
                outcome: crate::event::UpdateEventOutcome::Success(input),
            }),
            0
        );
    }

    // The lengths of Go's `json.Marshal` of each list, recorded from Go.
    #[test]
    fn used_deployment_versions_len_matches_go() {
        let cases: [(&[&str], usize); 11] = [
            (&[], 2),
            (&["d:v1"], 8),
            (&["deployment:build-1", "d:v2", ""], 32),
            (&["a\"b\\c"], 11),
            (&["<a>&b"], 24),
            (&["x\u{2028}y\u{2029}"], 18),
            (&["\u{8}\u{c}\n\r\t"], 14),
            (&["\u{0}\u{1}\u{1f}"], 22),
            (&["\u{7f}"], 5),
            (&["é", "日本", "🦀"], 22),
            (&["dé<p>:\u{2028}\u{2}\"\\", "\t", "plain"], 50),
        ];
        for (list, go_len) in cases {
            let list = list
                .iter()
                .map(|entry| (*entry).to_owned())
                .collect::<Vec<_>>();
            assert_eq!(used_deployment_versions_len(&list), go_len, "{list:?}");
        }
    }
}
