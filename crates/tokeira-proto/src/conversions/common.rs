//! Small shared conversions for public protobuf common types.

use crate::{
    conversions::ProtoConversionError,
    public::{
        common,
        temporal::api::{failure::v1 as failure_proto, taskqueue::v1 as taskqueue},
    },
};
use prost::Message as _;
use prost_types::{Duration as ProtoDuration, Timestamp};
use time::OffsetDateTime;
use tokeira_types::{
    Headers, Memo, Payload as DomainPayload, Payloads as DomainPayloads, RunId, SearchAttrValue,
    SearchAttributes as DomainSearchAttributes, TaskQueueName, TaskToken, WorkflowId,
};

/// The wire form of a stored payload. Metadata values are copied byte for
/// byte into the wire's `map<string,bytes>`
/// (`proto/upstream/temporal/api/common/v1/message.proto:34`).
pub fn payload_from_domain(value: &DomainPayload) -> common::Payload {
    common::Payload {
        metadata: value.metadata.clone(),
        data: value.data.clone(),
        external_payloads: value
            .external_payloads
            .iter()
            .map(|detail| common::payload::ExternalPayloadDetails {
                size_bytes: detail.size_bytes,
            })
            .collect(),
    }
}

/// The stored form of a wire payload, with every metadata value kept byte for
/// byte, including values that are not UTF-8. v1.32.0 stores a payload as part
/// of its proto message (`SerializeEvents`,
/// `common/persistence/serialization/serializer.go:193 @ v1.32.0`), so the
/// metadata an SDK codec writes reaches every reader exactly as it was sent.
pub fn payload_to_domain(value: &common::Payload) -> DomainPayload {
    DomainPayload {
        metadata: value.metadata.clone(),
        data: value.data.clone(),
        external_payloads: value
            .external_payloads
            .iter()
            .map(|detail| tokeira_types::ExternalPayloadDetail {
                size_bytes: detail.size_bytes,
            })
            .collect(),
    }
}

pub fn failure_to_payload(value: &failure_proto::Failure) -> DomainPayload {
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert("encoding".to_string(), b"temporal/failure+proto".to_vec());
    DomainPayload {
        data: value.encode_to_vec(),
        metadata,
        external_payloads: Vec::new(),
    }
}

/// The stored form of a failure the worker did not send.
///
/// RespondActivityTaskFailed may carry no failure, and v1.32.0 then records an
/// ActivityTaskFailed event whose failure is nil
/// (`service/history/api/respondactivitytaskfailed/api.go:99-116 @ v1.32.0`).
/// A recorded failure always names its encoding, even when the failure itself
/// is empty and encodes to no bytes, so a payload with neither bytes nor
/// metadata is free to mean "none" without a new stored shape.
pub fn absent_failure_payload() -> DomainPayload {
    DomainPayload {
        data: Vec::new(),
        metadata: std::collections::BTreeMap::new(),
        external_payloads: Vec::new(),
    }
}

/// Decode a stored failure, or `None` for [`absent_failure_payload`].
pub fn payload_to_optional_failure(value: &DomainPayload) -> Option<failure_proto::Failure> {
    (!(value.data.is_empty() && value.metadata.is_empty())).then(|| payload_to_failure(value))
}

pub fn payload_to_failure(value: &DomainPayload) -> failure_proto::Failure {
    failure_proto::Failure::decode(value.data.as_slice()).unwrap_or_else(|_| {
        failure_proto::Failure {
            message: String::from_utf8_lossy(&value.data).into_owned(),
            ..Default::default()
        }
    })
}

pub fn payloads_from_domain(values: &DomainPayloads) -> common::Payloads {
    common::Payloads {
        payloads: values.0.iter().map(payload_from_domain).collect(),
    }
}

pub fn payloads_to_domain(values: &common::Payloads) -> DomainPayloads {
    DomainPayloads(values.payloads.iter().map(payload_to_domain).collect())
}

pub fn headers_from_domain(value: &Headers) -> common::Header {
    common::Header {
        fields: value
            .0
            .iter()
            .map(|(k, v)| (k.clone(), payload_from_domain(v)))
            .collect(),
    }
}

pub fn headers_to_domain(value: &common::Header) -> Headers {
    Headers(
        value
            .fields
            .iter()
            .map(|(k, v)| (k.clone(), payload_to_domain(v)))
            .collect(),
    )
}

pub fn memo_from_domain(value: &Memo) -> common::Memo {
    common::Memo {
        fields: value
            .0
            .iter()
            .map(|(k, v)| (k.clone(), payload_from_domain(v)))
            .collect(),
    }
}

pub fn memo_to_domain(value: &common::Memo) -> Memo {
    Memo(
        value
            .fields
            .iter()
            .filter(|(_name, payload)| !is_temporal_nil_payload(payload))
            .map(|(k, v)| (k.clone(), payload_to_domain(v)))
            .collect(),
    )
}

/// Visibility returns the decoded list, including a compact `[]` for a present
/// empty list (common/persistence/visibility/store/sql/visibility_store.go:895-924
/// @ v1.32.0). Use [`search_attributes_without_nil_from_domain`] for maps
/// a worker can send back as workflow input.
pub fn search_attributes_from_domain(value: &DomainSearchAttributes) -> common::SearchAttributes {
    common::SearchAttributes {
        indexed_fields: value
            .0
            .iter()
            .map(|(name, val)| (name.clone(), search_attr_value_to_payload(val)))
            .collect(),
    }
}

pub fn search_attributes_to_domain(
    value: &common::SearchAttributes,
) -> Result<DomainSearchAttributes, ProtoConversionError> {
    Ok(DomainSearchAttributes(
        value
            .indexed_fields
            .iter()
            .map(|(name, val)| {
                // Internal-only predefined attributes are rejected before any
                // payload handling, with the verbatim v1.32.0 admission text
                // (`searchattribute/validator.go:135-137 @ v1.32.0`); the
                // whitelisted predefined set (BatcherUser etc.) stays settable.
                if tokeira_types::is_banned_predefined_search_attribute(name) {
                    return Err(ProtoConversionError::InvalidArgument(format!(
                        "{name} attribute can't be set in SearchAttributes"
                    )));
                }
                Ok((name, val))
            })
            .filter(
                |entry| !matches!(entry, Ok((_name, payload)) if is_temporal_nil_payload(payload)),
            )
            .map(|entry| {
                let (name, val) = entry?;
                Ok((name.clone(), search_attr_payload_to_domain(val)?))
            })
            .collect::<Result<_, ProtoConversionError>>()?,
    ))
}

/// Return whether a payload is a nil memo or search attribute value, which a
/// start leaves out: one whose data is empty, `null` or `[]`, whatever its
/// encoding.
///
/// Workflow-task upserts retain the distinction as a per-key clear operation.
/// This is v1.32.0's `isNilPayload`, which compares the data alone, as its
/// `FilterNilSearchAttributes` applies it to a start
/// (`common/payload/payload.go:84-95, 101-111 @ v1.32.0`). v1.31.0 left fewer
/// values out of a start: only a payload whose data is empty, as
/// `binary/null`'s is, or is exactly `[]`; a `json/plain` `null` was kept on
/// the started event (`FilterNilSearchAttributes`, `MergeMapOfPayload` and
/// `isEqual`, which compares the data alone, `common/payload/payload.go:65-92,
/// 98-108 @ v1.31.0`).
pub fn is_temporal_nil_payload(value: &common::Payload) -> bool {
    matches!(value.data.as_slice(), b"" | b"null" | b"[]")
}

/// Serialize a memo snapshot with nil fields dropped. The message itself is
/// always present, possibly with no fields: `DescribeWorkflowExecution` sets
/// it unconditionally (`service/history/api/describeworkflow/api.go:254-256
/// @ v1.32.0`), and SDKs read it without a presence check. Patch serialization
/// must not use this: there a nil value expresses deletion.
pub fn memo_without_nil_from_domain(value: &Memo) -> common::Memo {
    let mut memo = memo_from_domain(value);
    memo.fields
        .retain(|_, payload| !is_temporal_nil_payload(payload));
    memo
}

/// Describe always carries the map, even if admission removed every key
/// (service/history/api/describeworkflow/api.go:254-259 @ v1.32.0). A typed
/// empty list is a present value, including in runs loaded from history.
pub fn search_attributes_without_nil_from_domain(
    value: &DomainSearchAttributes,
) -> common::SearchAttributes {
    common::SearchAttributes {
        indexed_fields: value
            .0
            .iter()
            .map(|(name, value)| (name.clone(), search_attr_value_for_write(value)))
            .filter(|(_, payload)| !is_temporal_nil_payload(payload))
            .collect(),
    }
}

/// Encode a set operation so it survives another write. Temporal compares
/// original bytes and keeps both `[ ]` and `[[]]` but clears exactly `[]`
/// (common/payload/payload.go:66-95 @ v1.32.0). The typed map retains
/// presence but loses the spelling, so use the shortest non-clearing JSON
/// for a present empty list. Clears are separate patch operations.
pub fn search_attr_value_for_write(value: &SearchAttrValue) -> common::Payload {
    let mut payload = search_attr_value_to_payload(value);
    if matches!(value, SearchAttrValue::KeywordList(items) if items.is_empty()) {
        payload.data = b"[ ]".to_vec();
    }
    payload
}

/// Serialize a memo snapshot for a history event, omitting the message when
/// it has no non-nil field. Only the start, continue-as-new and child-start
/// events take this shape (`FilterNilMemo`, `common/payload/payload.go:117-126`,
/// called from `service/history/historybuilder/event_factory.go:73, 498, 872
/// @ v1.32.0`); describe keeps the message ([`memo_without_nil_from_domain`]).
pub fn filtered_memo_from_domain(value: &Memo) -> Option<common::Memo> {
    let memo = memo_without_nil_from_domain(value);
    (!memo.fields.is_empty()).then_some(memo)
}

/// Serialize search attributes for a history event, omitting the message when
/// it has no non-nil entry: `FilterNilSearchAttributes`
/// (`common/payload/payload.go:101-111`, called from the same three
/// `event_factory.go` sites as [`filtered_memo_from_domain`] @ v1.32.0).
pub fn filtered_search_attributes_from_domain(
    value: &DomainSearchAttributes,
) -> Option<common::SearchAttributes> {
    let attributes = search_attributes_without_nil_from_domain(value);
    (!attributes.indexed_fields.is_empty()).then_some(attributes)
}

/// Encode a search-attribute value in the standard Temporal wire format: the
/// bare JSON value with `encoding=json/plain` plus a `type` metadata key naming
/// the `IndexedValueType` (`common/searchattribute/sadefs/encode_value.go:15-23` +
/// `sadefs/util.go:22-33 @ v1.32.0`). Datetimes are RFC 3339 strings.
pub fn search_attr_value_to_payload(value: &SearchAttrValue) -> common::Payload {
    let (type_name, json) = match value {
        SearchAttrValue::Keyword(v) => ("Keyword", serde_json::json!(v)),
        SearchAttrValue::KeywordList(v) => ("KeywordList", serde_json::json!(v)),
        SearchAttrValue::Int(v) => ("Int", serde_json::json!(v)),
        SearchAttrValue::Double(v) => ("Double", serde_json::json!(v)),
        SearchAttrValue::Bool(v) => ("Bool", serde_json::json!(v)),
        SearchAttrValue::Datetime(v) => (
            "Datetime",
            serde_json::json!(tokeira_types::datetime_rfc3339(v)),
        ),
        SearchAttrValue::Text(v) => ("Text", serde_json::json!(v)),
    };
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert("encoding".to_string(), b"json/plain".to_vec());
    metadata.insert("type".to_string(), type_name.as_bytes().to_vec());
    common::Payload {
        metadata,
        data: serde_json::to_vec(&json).unwrap_or_default(),
        external_payloads: Vec::new(),
    }
}

/// The search attribute type a payload's `type` metadata names, by its short
/// name, such as `Keyword`. The value is read as v1.32.0 reads it: the short
/// name or the enum name, such as `INDEXED_VALUE_TYPE_KEYWORD`, compared byte
/// for byte (`GetMetadataType`, `common/searchattribute/sadefs/util.go:14-20
/// @ v1.32.0`; `IndexedValueTypeFromString`,
/// `enums/v1/common.go-helpers.pb.go:42-49` in `go.temporal.io/api` v1.63.5).
/// `None` for no metadata, `Unspecified`, or any other value, a value that isn't
/// UTF-8 included, all of which v1.32.0 reads as unspecified.
#[must_use]
pub fn search_attr_payload_type(value: &common::Payload) -> Option<&'static str> {
    match value.metadata.get("type").map(Vec::as_slice)? {
        b"Text" | b"INDEXED_VALUE_TYPE_TEXT" => Some("Text"),
        b"Keyword" | b"INDEXED_VALUE_TYPE_KEYWORD" => Some("Keyword"),
        b"Int" | b"INDEXED_VALUE_TYPE_INT" => Some("Int"),
        b"Double" | b"INDEXED_VALUE_TYPE_DOUBLE" => Some("Double"),
        b"Bool" | b"INDEXED_VALUE_TYPE_BOOL" => Some("Bool"),
        b"Datetime" | b"INDEXED_VALUE_TYPE_DATETIME" => Some("Datetime"),
        b"KeywordList" | b"INDEXED_VALUE_TYPE_KEYWORD_LIST" => Some("KeywordList"),
        _ => None,
    }
}

/// Decode the standard Temporal search-attribute wire payload: bare JSON data
/// (`payload.EncodeString` writes `encoding=json/plain` + the JSON value with
/// NO type metadata, `common/payload/payload.go:20-24 @ v1.32.0`), with the
/// optional `type` metadata key naming the `IndexedValueType` when the writer
/// knew it (`searchattribute/decode_value.go` reads it). Without a `type`
/// key the variant is inferred from the JSON shape — strings map to `Keyword`
/// (Temporal's default for unregistered string attributes; `Text`/`Datetime`
/// require an explicit type).
pub fn search_attr_payload_to_domain(
    value: &common::Payload,
) -> Result<SearchAttrValue, ProtoConversionError> {
    let invalid = |_| ProtoConversionError::MissingField("SearchAttributes: invalid payload data");
    let json: serde_json::Value = serde_json::from_slice(&value.data).map_err(invalid)?;
    let type_mismatch =
        || ProtoConversionError::MissingField("SearchAttributes: invalid payload data");
    match search_attr_payload_type(value) {
        Some("Keyword") => Ok(SearchAttrValue::Keyword(
            json.as_str().ok_or_else(type_mismatch)?.to_string(),
        )),
        Some("Text") => Ok(SearchAttrValue::Text(
            json.as_str().ok_or_else(type_mismatch)?.to_string(),
        )),
        Some("Int") => Ok(SearchAttrValue::Int(
            json.as_i64().ok_or_else(type_mismatch)?,
        )),
        Some("Double") => Ok(SearchAttrValue::Double(
            json.as_f64().ok_or_else(type_mismatch)?,
        )),
        Some("Bool") => Ok(SearchAttrValue::Bool(
            json.as_bool().ok_or_else(type_mismatch)?,
        )),
        Some("Datetime") => {
            let text = json.as_str().ok_or_else(type_mismatch)?;
            let parsed =
                OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339)
                    .map_err(|_| type_mismatch())?;
            Ok(SearchAttrValue::Datetime(parsed))
        }
        Some("KeywordList") => keyword_list_from_json(&json).ok_or_else(type_mismatch),
        // No (or unrecognised) type metadata: infer from the JSON shape.
        _ => match &json {
            serde_json::Value::String(text) => Ok(SearchAttrValue::Keyword(text.clone())),
            serde_json::Value::Bool(flag) => Ok(SearchAttrValue::Bool(*flag)),
            serde_json::Value::Number(number) => Ok(number
                .as_i64()
                .map(SearchAttrValue::Int)
                .or_else(|| number.as_f64().map(SearchAttrValue::Double))
                .ok_or_else(type_mismatch)?),
            serde_json::Value::Array(_) => keyword_list_from_json(&json).ok_or_else(type_mismatch),
            _ => Err(type_mismatch()),
        },
    }
}

fn keyword_list_from_json(json: &serde_json::Value) -> Option<SearchAttrValue> {
    // Without a namespace registry the payload can still name KeywordList.
    // Decode a single wrapped list just as the registered path does
    // (common/searchattribute/sadefs/encode_value.go:65-66,110-129 @ v1.32.0).
    let items = match json.as_array()?.as_slice() {
        [serde_json::Value::Array(inner)] => inner.as_slice(),
        items => items,
    };
    let values = items
        .iter()
        .map(|item| item.as_str().map(str::to_string))
        .collect::<Option<Vec<_>>>()?;
    Some(SearchAttrValue::KeywordList(values))
}

pub fn workflow_execution_from_ids(
    workflow_id: &WorkflowId,
    run_id: RunId,
) -> common::WorkflowExecution {
    common::WorkflowExecution {
        workflow_id: workflow_id.0.clone(),
        run_id: run_id.0.to_string(),
    }
}

pub fn task_queue_from_domain(value: &TaskQueueName) -> taskqueue::TaskQueue {
    taskqueue::TaskQueue {
        name: value.0.clone(),
        ..Default::default()
    }
}

pub fn task_queue_to_domain(value: &taskqueue::TaskQueue) -> TaskQueueName {
    TaskQueueName(value.name.clone())
}

pub fn encode_task_token(value: &TaskToken) -> Vec<u8> {
    serde_json::to_vec(value).unwrap_or_default()
}

pub fn decode_task_token(value: &[u8]) -> Result<TaskToken, ProtoConversionError> {
    serde_json::from_slice(value)
        .map_err(|err| ProtoConversionError::InvalidTaskToken(err.to_string()))
}

pub fn to_proto_timestamp(value: OffsetDateTime) -> Timestamp {
    let nanos = value.nanosecond();
    Timestamp {
        seconds: value.unix_timestamp(),
        nanos: nanos as i32,
    }
}

pub fn to_opt_proto_timestamp(value: Option<OffsetDateTime>) -> Option<Timestamp> {
    value.map(to_proto_timestamp)
}

pub fn to_proto_duration(value: time::Duration) -> ProtoDuration {
    let seconds = value.whole_seconds();
    let nanos = (value - time::Duration::seconds(seconds)).whole_nanoseconds();
    ProtoDuration {
        seconds,
        nanos: nanos as i32,
    }
}

pub fn to_opt_proto_duration(value: Option<time::Duration>) -> Option<ProtoDuration> {
    value.map(to_proto_duration)
}

/// The length of a wire duration that Temporal takes as it is sent, without a check: a
/// failure's requested retry delay, for example.
///
/// Every value has one, as Go's `AsDuration` gives it: what doesn't fit in 64 bits of
/// nanoseconds becomes the longest or the shortest that does. The seconds are looked at
/// first, so nanoseconds with the other sign don't bring an overflow back into range
/// (types/known/durationpb/duration.pb.go:171-187 @ google.golang.org/protobuf v1.36.11).
pub fn duration_value(value: &ProtoDuration) -> time::Duration {
    let nanos = value
        .seconds
        .checked_mul(1_000_000_000)
        .and_then(|seconds| seconds.checked_add(i64::from(value.nanos)))
        .unwrap_or(if value.seconds < 0 {
            i64::MIN
        } else {
            i64::MAX
        });
    time::Duration::nanoseconds(nanos)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn json_payload(data: &[u8]) -> common::Payload {
        let mut metadata = BTreeMap::new();
        metadata.insert("encoding".to_string(), b"json/plain".to_vec());
        common::Payload {
            metadata,
            data: data.to_vec(),
            external_payloads: Vec::new(),
        }
    }

    #[test]
    fn memo_conversion_filters_temporal_nil_payloads() {
        let memo = common::Memo {
            fields: BTreeMap::from([
                ("nil".to_string(), json_payload(b"null")),
                ("empty".to_string(), json_payload(b"[]")),
                ("kept".to_string(), json_payload(br#""value""#)),
            ]),
        };

        let converted = memo_to_domain(&memo);

        assert!(!converted.0.contains_key("nil"));
        assert!(!converted.0.contains_key("empty"));
        assert!(converted.0.contains_key("kept"));
    }

    // Feature: search-attribute wire codec — the BatcherUser corpus case:
    // payload.EncodeString("1.0.0") = {encoding=json/plain, data=b"\"1.0.0\"",
    // NO type metadata} must decode as Keyword (payload.go:20-24 @ v1.32.0).
    #[test]
    fn search_attribute_decodes_standard_wire_string() {
        let decoded = search_attr_payload_to_domain(&json_payload(br#""1.0.0""#))
            .expect("bare JSON string decodes");
        assert_eq!(decoded, SearchAttrValue::Keyword("1.0.0".to_string()));
    }

    #[test]
    fn search_attribute_round_trips_every_variant() {
        let values = vec![
            SearchAttrValue::Keyword("k".to_string()),
            SearchAttrValue::KeywordList(vec!["a".to_string(), "b".to_string()]),
            SearchAttrValue::Int(42),
            SearchAttrValue::Double(2.5),
            SearchAttrValue::Bool(true),
            SearchAttrValue::Datetime(OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()),
            SearchAttrValue::Text("full text".to_string()),
        ];
        for value in values {
            let payload = search_attr_value_to_payload(&value);
            assert_eq!(
                payload.metadata.get("encoding").map(Vec::as_slice),
                Some(b"json/plain".as_slice())
            );
            assert!(payload.metadata.contains_key("type"));
            let decoded = search_attr_payload_to_domain(&payload).expect("round trip");
            assert_eq!(decoded, value);
        }
    }

    #[test]
    fn payload_metadata_values_round_trip_byte_for_byte() {
        let wire = common::Payload {
            metadata: BTreeMap::from([
                ("encoding".to_string(), b"binary/encrypted".to_vec()),
                ("key-id".to_string(), vec![0xff, 0x00, 0xc3, 0x28, 0x80]),
                ("empty".to_string(), Vec::new()),
            ]),
            data: vec![1, 2, 3],
            external_payloads: vec![common::payload::ExternalPayloadDetails { size_bytes: 9 }],
        };
        let stored = payload_to_domain(&wire);
        assert_eq!(stored.metadata, wire.metadata);
        assert_eq!(payload_from_domain(&stored), wire);
    }

    #[test]
    fn search_attribute_type_is_compared_byte_for_byte() {
        let mut text = json_payload(br#""words""#);
        text.metadata.insert("type".to_string(), b"Text".to_vec());
        assert_eq!(
            search_attr_payload_to_domain(&text).expect("typed"),
            SearchAttrValue::Text("words".to_string())
        );
        // A type name with a byte that isn't UTF-8 names no type, so the value
        // is read from its JSON shape.
        text.metadata
            .insert("type".to_string(), b"Text\xff".to_vec());
        assert_eq!(
            search_attr_payload_to_domain(&text).expect("untyped"),
            SearchAttrValue::Keyword("words".to_string())
        );
    }

    // A type is named by its short name or its enum name, as v1.32.0's
    // `IndexedValueTypeFromString` reads it; any other name is unspecified.
    #[test]
    fn search_attribute_type_is_read_by_either_name() {
        for (name, data, expected) in [
            (
                &b"INDEXED_VALUE_TYPE_TEXT"[..],
                &br#""words""#[..],
                SearchAttrValue::Text("words".to_string()),
            ),
            (
                b"INDEXED_VALUE_TYPE_DOUBLE",
                b"3",
                SearchAttrValue::Double(3.0),
            ),
            (
                b"INDEXED_VALUE_TYPE_KEYWORD_LIST",
                br#"["a"]"#,
                SearchAttrValue::KeywordList(vec!["a".to_string()]),
            ),
            (b"Double", b"3", SearchAttrValue::Double(3.0)),
            (
                b"INDEXED_VALUE_TYPE_UNSPECIFIED",
                b"3",
                SearchAttrValue::Int(3),
            ),
            (b"indexed_value_type_double", b"3", SearchAttrValue::Int(3)),
        ] {
            let mut payload = json_payload(data);
            payload.metadata.insert("type".to_string(), name.to_vec());
            assert_eq!(
                search_attr_payload_to_domain(&payload).expect("decodes"),
                expected,
                "{}",
                String::from_utf8_lossy(name)
            );
        }
    }

    #[test]
    fn search_attribute_rejects_banned_predefined_names() {
        let attributes = common::SearchAttributes {
            indexed_fields: BTreeMap::from([(
                "TemporalWorkerDeploymentVersion".to_string(),
                json_payload(br#""1.0.0""#),
            )]),
        };
        let error = search_attributes_to_domain(&attributes).unwrap_err();
        assert_eq!(
            error.to_string(),
            "TemporalWorkerDeploymentVersion attribute can't be set in SearchAttributes"
        );
    }

    #[test]
    fn search_attribute_allows_whitelisted_predefined_names() {
        let attributes = common::SearchAttributes {
            indexed_fields: BTreeMap::from([(
                "BatcherUser".to_string(),
                json_payload(br#""1.0.0""#),
            )]),
        };
        let converted = search_attributes_to_domain(&attributes).expect("whitelisted");
        assert_eq!(
            converted.0.get("BatcherUser"),
            Some(&SearchAttrValue::Keyword("1.0.0".to_string()))
        );
    }

    #[test]
    fn search_attribute_conversion_filters_temporal_nil_payloads() {
        let attributes = common::SearchAttributes {
            indexed_fields: BTreeMap::from([
                ("nil".to_string(), json_payload(b"null")),
                ("empty".to_string(), json_payload(b"[]")),
                (
                    "kept".to_string(),
                    search_attr_value_to_payload(&SearchAttrValue::Keyword("value".to_string())),
                ),
            ]),
        };

        let converted = search_attributes_to_domain(&attributes).expect("search attributes");

        assert!(!converted.0.contains_key("nil"));
        assert!(!converted.0.contains_key("empty"));
        assert!(converted.0.contains_key("kept"));
    }

    #[test]
    fn present_empty_list_round_trips_through_describe_and_history() {
        let values = search_attributes_to_domain(&common::SearchAttributes {
            indexed_fields: BTreeMap::from([
                ("Tags".into(), json_payload(b"[[]]")),
                ("Spaced".into(), json_payload(b"[ ]")),
                ("Cleared".into(), json_payload(b"[]")),
            ]),
        })
        .unwrap();
        assert_eq!(values.0.len(), 2);
        for key in ["Tags", "Spaced"] {
            assert_eq!(values.0[key], SearchAttrValue::KeywordList(Vec::new()));
        }
        let describe = search_attributes_without_nil_from_domain(&values);
        assert_eq!(search_attributes_to_domain(&describe).unwrap(), values);
        assert_eq!(
            filtered_search_attributes_from_domain(&values),
            Some(describe)
        );
        assert_eq!(
            search_attributes_from_domain(&values).indexed_fields["Tags"].data,
            b"[]"
        );
    }

    #[test]
    fn describe_shape_keeps_empty_messages_and_event_shape_omits_them() {
        let all_nil_memo = Memo(BTreeMap::from([(
            "nil".to_string(),
            tokeira_types::Payload::new(b"null".to_vec()),
        )]));
        let all_nil_search = search_attributes_to_domain(&common::SearchAttributes {
            indexed_fields: BTreeMap::from([("empty".to_string(), json_payload(b"[]"))]),
        })
        .unwrap();

        assert!(
            memo_without_nil_from_domain(&all_nil_memo)
                .fields
                .is_empty()
        );
        assert!(
            search_attributes_without_nil_from_domain(&all_nil_search)
                .indexed_fields
                .is_empty()
        );
        assert_eq!(filtered_memo_from_domain(&all_nil_memo), None);
        assert_eq!(
            filtered_search_attributes_from_domain(&all_nil_search),
            None
        );

        let mut mixed_memo = all_nil_memo.clone();
        mixed_memo.0.insert(
            "kept".to_string(),
            tokeira_types::Payload::new(br#""value""#.to_vec()),
        );
        let kept = memo_without_nil_from_domain(&mixed_memo);
        assert_eq!(kept.fields.keys().collect::<Vec<_>>(), vec!["kept"]);
        assert_eq!(filtered_memo_from_domain(&mixed_memo), Some(kept));
    }
}
