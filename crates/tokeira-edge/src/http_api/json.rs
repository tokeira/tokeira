//! Canonical protobuf JSON and Temporal payload-shorthand transforms.

use std::{collections::HashMap, sync::OnceLock};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use prost_reflect::{
    DeserializeOptions, DynamicMessage, Kind, MapKey, MessageDescriptor, ReflectMessage,
    Value as ProtoValue,
};
use serde_json::{Map, Value};

use super::{
    HttpApiError,
    go_json::{self, Target},
};

const PAYLOAD: &str = "temporal.api.common.v1.Payload";
const PAYLOADS: &str = "temporal.api.common.v1.Payloads";
const ENCODING: &str = "encoding";
const MESSAGE_TYPE: &str = "messageType";
const PROTO_TYPE_KEY: &str = "_protoMessageType";

/// Nexus uses canonical protobuf JSON with unknown fields discarded. Share
/// the HTTP schema so nested payloads, enums and durations decode consistently
/// (common/sdk/converter.go:11-17 and common/nexus/failure.go:198-207 @ v1.32.0).
pub(crate) fn decode_nexus_json<T: prost::Message + Default>(
    name: &str,
    data: &[u8],
) -> Result<T, String> {
    let descriptor = nexus_descriptor(name);
    let mut deserializer = serde_json::Deserializer::from_slice(data);
    let message = DynamicMessage::deserialize_with_options(
        descriptor,
        &mut deserializer,
        &DeserializeOptions::new().deny_unknown_fields(false),
    )
    .map_err(|err| format!("unable to decode: {err}"))?;
    deserializer
        .end()
        .map_err(|err| format!("unable to decode: {err}"))?;
    message
        .transcode_to()
        .map_err(|err| format!("unable to decode: {err}"))
}

fn nexus_descriptor(name: &str) -> MessageDescriptor {
    static CATALOG: OnceLock<super::HttpApiCatalog> = OnceLock::new();
    CATALOG
        .get_or_init(|| super::HttpApiCatalog::pinned().expect("vendored API catalog"))
        .pool()
        .get_message_by_name(name)
        .expect("vendored Nexus message type")
}

// The SDK's json/plain converter uses encoding/json on generated Go structs
// (common/sdk/converter.go:11-17 and chasm/nexus_operation_processor.go:81-87 @ v1.32.0,
// converter/json_payload_converter.go:29-30 @ v1.44.0). Their JSON tags use
// proto names, enums are numbers and durations are ordinary nested structs.
pub(crate) fn decode_nexus_plain<T: prost::Message + Default>(
    name: &str,
    data: &[u8],
) -> Result<Option<T>, String> {
    let value: Value =
        serde_json::from_slice(data).map_err(|err| format!("unable to decode: {err}"))?;
    if value.is_null() {
        return Ok(None);
    }
    plain_message(nexus_descriptor(name), &value)?
        .transcode_to()
        .map(Some)
        .map_err(|err| format!("unable to decode: {err}"))
}

fn plain_message(descriptor: MessageDescriptor, value: &Value) -> Result<DynamicMessage, String> {
    let mut message = DynamicMessage::new(descriptor.clone());
    let object = value.as_object().ok_or_else(|| {
        format!(
            "unable to decode: expected object for {}",
            descriptor.name()
        )
    })?;
    for (key, value) in object {
        let Some(field) = descriptor
            .fields()
            .find(|field| field.name().eq_ignore_ascii_case(key))
        else {
            continue;
        };
        if value.is_null()
            || field
                .containing_oneof()
                .is_some_and(|oneof| !oneof.name().starts_with('_'))
        {
            continue;
        }
        let kind = field.kind();
        let decoded = if field.is_map() {
            let Kind::Message(entry) = kind else {
                unreachable!()
            };
            let values = value
                .as_object()
                .ok_or_else(|| format!("unable to decode: expected map for {key}"))?;
            let kind = entry.map_entry_value_field().kind();
            ProtoValue::Map(
                values
                    .iter()
                    .map(|(name, val)| Ok((MapKey::String(name.clone()), plain_value(&kind, val)?)))
                    .collect::<Result<_, String>>()?,
            )
        } else if field.is_list() {
            let values = value
                .as_array()
                .ok_or_else(|| format!("unable to decode: expected array for {key}"))?;
            ProtoValue::List(
                values
                    .iter()
                    .map(|val| plain_value(&kind, val))
                    .collect::<Result<_, _>>()?,
            )
        } else {
            plain_value(&kind, value)?
        };
        message
            .try_set_field(&field, decoded)
            .map_err(|err| format!("unable to decode: {err}"))?;
    }
    Ok(message)
}

fn plain_value(kind: &Kind, value: &Value) -> Result<ProtoValue, String> {
    let invalid = || "unable to decode: invalid JSON field value".to_owned();
    match kind {
        Kind::Message(descriptor) => {
            plain_message(descriptor.clone(), value).map(ProtoValue::Message)
        }
        Kind::String => value
            .as_str()
            .map(|s| ProtoValue::String(s.to_owned()))
            .ok_or_else(invalid),
        Kind::Bytes => STANDARD
            .decode(value.as_str().ok_or_else(invalid)?)
            .map(|data| ProtoValue::Bytes(data.into()))
            .map_err(|_| invalid()),
        Kind::Enum(_) => value
            .as_i64()
            .and_then(|n| i32::try_from(n).ok())
            .map(ProtoValue::EnumNumber)
            .ok_or_else(invalid),
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => value
            .as_i64()
            .and_then(|n| i32::try_from(n).ok())
            .map(ProtoValue::I32)
            .ok_or_else(invalid),
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => {
            value.as_i64().map(ProtoValue::I64).ok_or_else(invalid)
        }
        Kind::Uint32 | Kind::Fixed32 => value
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .map(ProtoValue::U32)
            .ok_or_else(invalid),
        Kind::Uint64 | Kind::Fixed64 => value.as_u64().map(ProtoValue::U64).ok_or_else(invalid),
        Kind::Float => value
            .as_f64()
            .map(|n| ProtoValue::F32(n as f32))
            .ok_or_else(invalid),
        Kind::Double => value.as_f64().map(ProtoValue::F64).ok_or_else(invalid),
        Kind::Bool => value.as_bool().map(ProtoValue::Bool).ok_or_else(invalid),
    }
}

/// Selected Temporal JSON representation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JsonRepresentation {
    /// Whether eligible Temporal Payload values use shorthand JSON.
    pub payload_shorthand: bool,
    /// Whether JSON uses two-space indentation.
    pub pretty: bool,
}

impl JsonRepresentation {
    /// Resolve the outbound representation from Accept plus Temporal's query overrides.
    pub fn outbound(accept: Option<&str>, query: Option<&str>) -> Self {
        let media = accept.unwrap_or("application/json");
        let mut result = match media.split(',').next().unwrap_or(media).trim() {
            "application/json+pretty" => Self {
                payload_shorthand: true,
                pretty: true,
            },
            "application/json+no-payload-shorthand" => Self {
                payload_shorthand: false,
                pretty: false,
            },
            "application/json+pretty+no-payload-shorthand" => Self {
                payload_shorthand: false,
                pretty: true,
            },
            _ => Self {
                payload_shorthand: true,
                pretty: false,
            },
        };
        if let Some(query) = query {
            for (name, _) in url::form_urlencoded::parse(query.as_bytes()) {
                match name.as_ref() {
                    "pretty" => result.pretty = true,
                    "noPayloadShorthand" => result.payload_shorthand = false,
                    _ => {}
                }
            }
        }
        result
    }

    /// Resolve the inbound representation from Content-Type.
    pub fn inbound(content_type: Option<&str>) -> Self {
        let media = content_type
            .and_then(|value| value.split(';').next())
            .unwrap_or("application/json")
            .trim();
        match media {
            "application/json+pretty" => Self {
                payload_shorthand: true,
                pretty: true,
            },
            "application/json+no-payload-shorthand" => Self {
                payload_shorthand: false,
                pretty: false,
            },
            "application/json+pretty+no-payload-shorthand" => Self {
                payload_shorthand: false,
                pretty: true,
            },
            _ => Self {
                payload_shorthand: true,
                pretty: false,
            },
        }
    }

    /// Temporal media type corresponding to this representation.
    pub fn content_type(self) -> &'static str {
        match (self.payload_shorthand, self.pretty) {
            (true, false) => "application/json",
            (true, true) => "application/json+pretty",
            (false, false) => "application/json+no-payload-shorthand",
            (false, true) => "application/json+pretty+no-payload-shorthand",
        }
    }
}

/// Decode canonical protobuf JSON, optionally expanding Temporal payload shorthand first.
pub fn decode_json_message(
    descriptor: MessageDescriptor,
    bytes: &[u8],
    shorthand: bool,
) -> Result<DynamicMessage, HttpApiError> {
    let mut value: Value = serde_json::from_slice(bytes)
        .map_err(|error| HttpApiError::InvalidRequest(error.to_string()))?;
    if shorthand {
        expand_message(&descriptor, &mut value)?;
    }
    dynamic_from_value(descriptor, &value)
}

/// Encode canonical protobuf JSON, optionally contracting eligible Temporal payloads.
pub fn encode_json_message(
    message: &DynamicMessage,
    representation: JsonRepresentation,
) -> Result<Vec<u8>, HttpApiError> {
    let mut value = serde_json::to_value(message)
        .map_err(|error| HttpApiError::InvalidGrpcResponse(error.to_string()))?;
    if representation.payload_shorthand {
        contract_message(&message.descriptor(), &mut value)?;
    }
    if representation.pretty {
        serde_json::to_vec_pretty(&value)
    } else {
        serde_json::to_vec(&value)
    }
    .map_err(|error| HttpApiError::InvalidGrpcResponse(error.to_string()))
}

fn dynamic_from_value(
    descriptor: MessageDescriptor,
    value: &Value,
) -> Result<DynamicMessage, HttpApiError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|error| HttpApiError::InvalidRequest(error.to_string()))?;
    let mut deserializer = serde_json::Deserializer::from_slice(&bytes);
    let message = DynamicMessage::deserialize(descriptor, &mut deserializer)
        .map_err(|error| HttpApiError::InvalidRequest(error.to_string()))?;
    deserializer
        .end()
        .map_err(|error| HttpApiError::InvalidRequest(error.to_string()))?;
    Ok(message)
}

fn expand_message(descriptor: &MessageDescriptor, value: &mut Value) -> Result<(), HttpApiError> {
    match descriptor.full_name() {
        PAYLOAD => return expand_payload(value),
        PAYLOADS => return expand_payloads(value),
        _ => {}
    }
    let Some(object) = value.as_object_mut() else {
        return Ok(());
    };
    for field in descriptor.fields() {
        let key = if object.contains_key(field.json_name()) {
            field.json_name()
        } else if object.contains_key(field.name()) {
            field.name()
        } else {
            continue;
        };
        let Some(field_value) = object.get_mut(key) else {
            continue;
        };
        transform_field(
            field.kind(),
            field.is_list(),
            field.is_map(),
            field_value,
            true,
        )?;
    }
    Ok(())
}

fn contract_message(descriptor: &MessageDescriptor, value: &mut Value) -> Result<(), HttpApiError> {
    match descriptor.full_name() {
        PAYLOAD => return contract_payload_in_place(value),
        PAYLOADS => return contract_payloads(value),
        _ => {}
    }
    let Some(object) = value.as_object_mut() else {
        return Ok(());
    };
    for field in descriptor.fields() {
        let key = field.json_name();
        let Some(field_value) = object.get_mut(key) else {
            continue;
        };
        transform_field(
            field.kind(),
            field.is_list(),
            field.is_map(),
            field_value,
            false,
        )?;
    }
    Ok(())
}

fn transform_field(
    kind: Kind,
    is_list: bool,
    is_map: bool,
    value: &mut Value,
    expanding: bool,
) -> Result<(), HttpApiError> {
    let Kind::Message(message) = kind else {
        return Ok(());
    };
    if is_map {
        // A map field's kind is its generated entry message; the JSON object's
        // values are that entry's `value` field. Temporal's JSON codec treats
        // each map value as a message of the value's own type, so a Payload in
        // a map (a memo, search attributes or header field) takes the shorthand
        // like any other (`marshalMap`, `unmarshalMap`,
        // internal/protojson/json_marshal.go:321-336, json_unmarshal.go:601-604
        // in go.temporal.io/api v1.63.5, the module v1.32.0 builds against).
        let Kind::Message(message) = message.map_entry_value_field().kind() else {
            return Ok(());
        };
        if let Some(values) = value.as_object_mut() {
            for value in values.values_mut() {
                if expanding {
                    expand_message(&message, value)?;
                } else {
                    contract_message(&message, value)?;
                }
            }
        }
    } else if is_list {
        if let Some(values) = value.as_array_mut() {
            for value in values {
                if expanding {
                    expand_message(&message, value)?;
                } else {
                    contract_message(&message, value)?;
                }
            }
        }
    } else if expanding {
        expand_message(&message, value)?;
    } else {
        contract_message(&message, value)?;
    }
    Ok(())
}

fn expand_payloads(value: &mut Value) -> Result<(), HttpApiError> {
    if value.is_null() {
        *value = Value::Object(Map::new());
        return Ok(());
    }
    let Some(values) = value.as_array_mut() else {
        // A `Payloads` object isn't shorthand for the list, but v1.32.0 decodes
        // it as the message it is, and each member as a `Payload`, which takes
        // the shorthand: `{"payloads":[1,"two",{"a":1}]}` holds three
        // `json/plain` payloads (`Payloads.MaybeUnmarshalProtoJSON` and
        // `Payload.MaybeUnmarshalProtoJSON`,
        // internal/temporalcommonv1/payload_json.go:284-287, 334-348 in
        // go.temporal.io/api v1.63.5).
        if let Some(members) = value
            .as_object_mut()
            .and_then(|object| object.get_mut("payloads"))
            .and_then(Value::as_array_mut)
        {
            for member in members {
                expand_payload(member)?;
            }
        }
        return Ok(());
    };
    for value in values.iter_mut() {
        expand_payload(value)?;
    }
    let payloads = std::mem::take(values);
    *value = serde_json::json!({ "payloads": payloads });
    Ok(())
}

fn expand_payload(value: &mut Value) -> Result<(), HttpApiError> {
    if is_canonical_payload(value) {
        return Ok(());
    }
    let (encoding, message_type, data) = match value {
        Value::Null => ("binary/null", None, Vec::new()),
        Value::Object(object) if object.contains_key(PROTO_TYPE_KEY) => {
            let message_type = object
                .remove(PROTO_TYPE_KEY)
                .and_then(|value| value.as_str().map(ToOwned::to_owned))
                .ok_or_else(|| {
                    HttpApiError::InvalidRequest(format!(
                        "internal key `{PROTO_TYPE_KEY}` should have type string"
                    ))
                })?;
            let data = serde_json::to_vec(object)
                .map_err(|error| HttpApiError::InvalidRequest(error.to_string()))?;
            ("json/protobuf", Some(message_type), data)
        }
        _ => {
            let data = serde_json::to_vec(value)
                .map_err(|error| HttpApiError::InvalidRequest(error.to_string()))?;
            ("json/plain", None, data)
        }
    };
    let mut metadata = Map::new();
    metadata.insert(
        ENCODING.to_owned(),
        Value::String(STANDARD.encode(encoding.as_bytes())),
    );
    if let Some(message_type) = message_type {
        metadata.insert(
            MESSAGE_TYPE.to_owned(),
            Value::String(STANDARD.encode(message_type.as_bytes())),
        );
    }
    let mut payload = Map::new();
    payload.insert("metadata".to_owned(), Value::Object(metadata));
    if !data.is_empty() {
        payload.insert("data".to_owned(), Value::String(STANDARD.encode(data)));
    }
    *value = Value::Object(payload);
    Ok(())
}

fn is_canonical_payload(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    let Some(metadata) = object.get("metadata").and_then(Value::as_object) else {
        return false;
    };
    let Some(encoding) = metadata.get(ENCODING).and_then(Value::as_str) else {
        return false;
    };
    let Ok(encoding) = STANDARD.decode(encoding) else {
        return false;
    };
    if encoding == b"binary/null" && !object.contains_key("data") {
        return true;
    }
    if object.len() != 2 || !object.get("data").is_some_and(Value::is_string) {
        return false;
    }
    object
        .get("data")
        .and_then(Value::as_str)
        .is_some_and(|data| STANDARD.decode(data).is_ok())
        && metadata.values().all(|value| {
            value
                .as_str()
                .is_some_and(|value| STANDARD.decode(value).is_ok())
        })
}

fn contract_payloads(value: &mut Value) -> Result<(), HttpApiError> {
    let Some(object) = value.as_object_mut() else {
        return Ok(());
    };
    let Some(payloads) = object.get_mut("payloads").and_then(Value::as_array_mut) else {
        *value = Value::Array(Vec::new());
        return Ok(());
    };
    // v1.32.0 converts the members in order and stops at the first that has no
    // shorthand or fails. A failure there fails the list; a member without a
    // shorthand leaves the list in the canonical `{"payloads":[...]}` form, and
    // each member is then written on its own, as shorthand where it has one
    // (`Payloads.MaybeMarshalProtoJSON`,
    // internal/temporalcommonv1/payload_json.go:240-262, and `marshalMessage`,
    // internal/protojson/json_marshal.go:184-191, in go.temporal.io/api v1.63.5).
    // So a `json/plain` `1` beside a `binary/plain` member is written as
    // `{"payloads":[1,{...}]}`, and a member after that one that fails names
    // `*common.Payload`, not `*common.Payloads`.
    let mut shorthand = Vec::with_capacity(payloads.len());
    for payload in payloads.iter() {
        match payload_shorthand(payload)? {
            Shorthand::Value(value) => shorthand.push(value),
            Shorthand::Unhandled => {
                for payload in payloads.iter_mut() {
                    contract_payload_in_place(payload)?;
                }
                return Ok(());
            }
            Shorthand::Failed(error) => return Err(shorthand_failure("Payloads", &error)),
        }
    }
    *value = Value::Array(shorthand);
    Ok(())
}

fn contract_payload_in_place(value: &mut Value) -> Result<(), HttpApiError> {
    match payload_shorthand(value)? {
        Shorthand::Value(shorthand) => *value = shorthand,
        Shorthand::Unhandled => {}
        Shorthand::Failed(error) => return Err(shorthand_failure("Payload", &error)),
    }
    Ok(())
}

/// v1.32.0's message for a payload whose data can't be written as shorthand: the
/// protojson encoder wraps the decoder's error with the Go type of the message
/// that failed (`marshalMessage`, internal/protojson/json_marshal.go:185-187 in
/// go.temporal.io/api v1.63.5), and the frontend answers it with code 2, as
/// `serviceerror.ToStatus` gives an error that carries no status
/// (`errorHandler`, service/frontend/http_api_server.go:287-317 @ v1.32.0).
fn shorthand_failure(message: &str, error: &str) -> HttpApiError {
    HttpApiError::PayloadShorthand(format!(
        "MaybeMarshalProtoJSON impl for *common.{message} failed: {error}"
    ))
}

/// What one payload becomes under the shorthand (`toJSONShorthand`,
/// internal/temporalcommonv1/payload_json.go:350-385 in go.temporal.io/api
/// v1.63.5).
#[derive(Debug)]
enum Shorthand {
    /// The payload is written as this value.
    Value(Value),
    /// The payload has no shorthand and is written in the canonical form.
    Unhandled,
    /// The payload's data can't be decoded; the text is Go's error.
    Failed(String),
}

fn payload_shorthand(value: &Value) -> Result<Shorthand, HttpApiError> {
    let Some(object) = value.as_object() else {
        return Ok(Shorthand::Unhandled);
    };
    let Some(metadata_object) = object.get("metadata").and_then(Value::as_object) else {
        return Ok(Shorthand::Unhandled);
    };
    let metadata = decode_metadata(metadata_object)?;
    let encoding = metadata
        .get(ENCODING)
        .map(Vec::as_slice)
        .unwrap_or_default();
    match encoding {
        // A `binary/null` payload, whatever else it holds, and `json/plain`
        // data `null` both leave v1.32.0 a nil value, which it writes as the
        // canonical `binary/null` payload, not as `null` (`marshal`,
        // internal/temporalcommonv1/payload_json.go:204-220, 354-356).
        b"binary/null" => Ok(Shorthand::Value(binary_null())),
        b"json/plain" if metadata.len() == 1 => {
            let data = decode_payload_data(object)?;
            Ok(match serde_json::from_slice(&data) {
                Ok(Value::Null) => Shorthand::Value(binary_null()),
                Ok(decoded) => Shorthand::Value(decoded),
                Err(error) => Shorthand::Failed(go_json_error(&data, Target::Any, &error)),
            })
        }
        b"json/protobuf" if metadata.len() == 2 => {
            // The message type is written as a JSON string, so one that isn't
            // UTF-8 keeps the canonical form, whose base64 carries its bytes.
            // This is a deliberate difference: v1.32.0 answers 200 with a body
            // that isn't JSON. Its encoder writes the message type up to the
            // first byte that isn't UTF-8 and returns an error without closing
            // the string (`appendString`, internal/protojson/json/encode.go:91-98),
            // the shorthand writer drops that error (`marshalValue`,
            // internal/temporalcommonv1/payload_json.go:164-178, 196), and the
            // rest of the object follows, so the type `pkg.` `ff` `Name` comes
            // out as `"_protoMessageType":"pkg.,"value":1` (go.temporal.io/api
            // v1.63.5, the module v1.32.0 builds against).
            let Some(message_type) = metadata
                .get(MESSAGE_TYPE)
                .filter(|value| !value.is_empty())
                .and_then(|value| std::str::from_utf8(value).ok())
            else {
                return Ok(Shorthand::Unhandled);
            };
            let data = decode_payload_data(object)?;
            Ok(match serde_json::from_slice(&data) {
                // Data `null` decodes to a nil map, which takes no message type
                // and is written as `{}` (payload_json.go:366-381, 172-176).
                Ok(Value::Null) => Shorthand::Value(Value::Object(Map::new())),
                Ok(Value::Object(mut decoded)) => {
                    decoded.insert(
                        PROTO_TYPE_KEY.to_owned(),
                        Value::String(message_type.to_owned()),
                    );
                    Shorthand::Value(Value::Object(decoded))
                }
                Ok(_) => Shorthand::Failed(
                    go_json::unmarshal_error(&data, Target::Object).unwrap_or_else(|| {
                        "json/protobuf payload data is not an object".to_owned()
                    }),
                ),
                Err(error) => Shorthand::Failed(go_json_error(&data, Target::Object, &error)),
            })
        }
        // Any other encoding has no shorthand and keeps the canonical form, as
        // in v1.32.0: `toJSONShorthand` reports it unhandled, and an unhandled
        // payload is written canonically with the error dropped
        // (internal/temporalcommonv1/payload_json.go:248-250, 325-327, 382-383
        // and internal/protojson/json_marshal.go:184-191 in go.temporal.io/api
        // v1.63.5).
        _ => Ok(Shorthand::Unhandled),
    }
}

/// Go's error for data Tokeira's decoder refused. Data Go reads, such as a
/// string that isn't UTF-8 or nesting deeper than serde_json's bound, keeps
/// serde_json's text, a difference `.kiro/specs/edge-http-api-gateway/` records.
fn go_json_error(data: &[u8], target: Target, error: &serde_json::Error) -> String {
    go_json::unmarshal_error(data, target).unwrap_or_else(|| error.to_string())
}

fn binary_null() -> Value {
    serde_json::json!({
        "metadata": { ENCODING: STANDARD.encode(b"binary/null") }
    })
}

fn decode_metadata(object: &Map<String, Value>) -> Result<HashMap<String, Vec<u8>>, HttpApiError> {
    object
        .iter()
        .map(|(key, value)| {
            let encoded = value.as_str().ok_or_else(|| {
                HttpApiError::InvalidGrpcResponse("payload metadata is not base64 text".to_owned())
            })?;
            STANDARD
                .decode(encoded)
                .map(|value| (key.clone(), value))
                .map_err(|error| HttpApiError::InvalidGrpcResponse(error.to_string()))
        })
        .collect()
}

fn decode_payload_data(object: &Map<String, Value>) -> Result<Vec<u8>, HttpApiError> {
    let encoded = object
        .get("data")
        .and_then(Value::as_str)
        .unwrap_or_default();
    STANDARD
        .decode(encoded)
        .map_err(|error| HttpApiError::InvalidGrpcResponse(error.to_string()))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use prost::Message as _;
    use prost_reflect::DescriptorPool;

    use super::*;

    fn pool() -> DescriptorPool {
        DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET).expect("descriptor")
    }

    /// A JSON field mask names its paths in lowerCamel, as protojson reads
    /// it: each is turned into the proto name the gRPC call requires, and a
    /// JSON path that already holds `_` is refused
    /// (google.golang.org/protobuf v1.36.10 encoding/protojson
    /// `unmarshalFieldMask`). So an HTTP caller's
    /// `priority.priorityKey` reaches UpdateWorkflowExecutionOptions as
    /// `priority.priority_key`.
    #[test]
    fn a_json_field_mask_is_read_as_protojson_reads_it() {
        let descriptor = || {
            pool()
                .get_message_by_name(
                    "temporal.api.workflowservice.v1.UpdateWorkflowExecutionOptionsRequest",
                )
                .expect("UpdateWorkflowExecutionOptionsRequest")
        };
        let message = decode_json_message(
            descriptor(),
            br#"{"updateMask":"versioningOverride,priority.priorityKey,priority.fairnessWeight"}"#,
            false,
        )
        .expect("decode");
        let request =
            tokeira_proto::workflowservice::UpdateWorkflowExecutionOptionsRequest::decode(
                message.encode_to_vec().as_slice(),
            )
            .expect("the request");
        assert_eq!(
            request.update_mask.expect("the mask").paths,
            [
                "versioning_override",
                "priority.priority_key",
                "priority.fairness_weight"
            ]
        );
        assert!(
            decode_json_message(
                descriptor(),
                br#"{"updateMask":"priority.priority_key"}"#,
                false
            )
            .is_err()
        );
    }

    #[test]
    fn payloads_shorthand_round_trips_through_canonical_wire_value() {
        let descriptor = pool()
            .get_message_by_name("temporal.api.common.v1.Payloads")
            .expect("Payloads");
        let shorthand =
            br#"[{"someField":"value"},null,{"name":"x","_protoMessageType":"pkg.Msg"}]"#;
        let message = decode_json_message(descriptor, shorthand, true).expect("decode");
        let encoded = encode_json_message(
            &message,
            JsonRepresentation {
                payload_shorthand: true,
                pretty: false,
            },
        )
        .expect("encode");
        assert_eq!(
            serde_json::from_slice::<Value>(&encoded).expect("JSON"),
            serde_json::json!([
                {"someField": "value"},
                {"metadata": {"encoding": "YmluYXJ5L251bGw="}},
                {"name": "x", "_protoMessageType": "pkg.Msg"}
            ])
        );
    }

    // A Payload that is a map's value takes the shorthand in both directions,
    // as one in a list or a plain field does: a memo, header or search
    // attribute field written `"key": "value"` is read as a `json/plain`
    // payload and written back the same way (`marshalMap`, `unmarshalMap`,
    // internal/protojson/json_marshal.go:321-336, json_unmarshal.go:601-604 in
    // go.temporal.io/api v1.63.5).
    #[test]
    fn payload_shorthand_applies_to_map_values() {
        let descriptor = || {
            pool()
                .get_message_by_name(
                    "temporal.api.workflowservice.v1.StartWorkflowExecutionRequest",
                )
                .expect("StartWorkflowExecutionRequest")
        };
        let shorthand = serde_json::json!({
            "workflowId": "wf",
            "input": ["argument"],
            "memo": {"fields": {"note": "remember", "count": 3, "nothing": null}},
            "header": {"fields": {"trace": {"id": "abc"}}},
            "searchAttributes": {
                "indexedFields": {"CustomKeywordField": "value", "CustomIntField": 7}
            }
        });
        let message = decode_json_message(
            descriptor(),
            &serde_json::to_vec(&shorthand).expect("JSON"),
            true,
        )
        .expect("decode");
        let request = tokeira_proto::workflowservice::StartWorkflowExecutionRequest::decode(
            message.encode_to_vec().as_slice(),
        )
        .expect("the request");
        let memo = request.memo.expect("memo").fields;
        assert_eq!(memo["note"].metadata["encoding"], b"json/plain");
        assert_eq!(memo["note"].data, br#""remember""#);
        assert_eq!(memo["count"].data, b"3");
        assert_eq!(memo["nothing"].metadata["encoding"], b"binary/null");
        assert!(memo["nothing"].data.is_empty());
        assert_eq!(
            request.header.expect("header").fields["trace"].data,
            br#"{"id":"abc"}"#
        );
        let attributes = request
            .search_attributes
            .expect("search attributes")
            .indexed_fields;
        assert_eq!(attributes["CustomKeywordField"].data, br#""value""#);
        assert_eq!(attributes["CustomIntField"].data, b"7");

        let encoded = encode_json_message(
            &message,
            JsonRepresentation {
                payload_shorthand: true,
                pretty: false,
            },
        )
        .expect("encode");
        let mut written = shorthand.clone();
        written["memo"]["fields"]["nothing"] = binary_null();
        assert_eq!(
            serde_json::from_slice::<Value>(&encoded).expect("JSON"),
            written
        );

        // Without the shorthand the map's values stay canonical payloads.
        let canonical = encode_json_message(
            &message,
            JsonRepresentation {
                payload_shorthand: false,
                pretty: false,
            },
        )
        .expect("encode");
        let canonical: Value = serde_json::from_slice(&canonical).expect("JSON");
        assert_eq!(
            canonical["memo"]["fields"]["note"],
            serde_json::json!({
                "metadata": {"encoding": STANDARD.encode("json/plain")},
                "data": STANDARD.encode(r#""remember""#)
            })
        );
        // The canonical form is still read when the shorthand is on.
        let reread = decode_json_message(
            descriptor(),
            &serde_json::to_vec(&canonical).expect("JSON"),
            true,
        )
        .expect("decode");
        assert_eq!(
            tokeira_proto::workflowservice::StartWorkflowExecutionRequest::decode(
                reread.encode_to_vec().as_slice(),
            )
            .expect("the request"),
            tokeira_proto::workflowservice::StartWorkflowExecutionRequest::decode(
                message.encode_to_vec().as_slice(),
            )
            .expect("the request")
        );
    }

    // A map whose values are not messages is left as it is.
    #[test]
    fn a_map_of_scalars_is_untouched_by_the_shorthand() {
        let descriptor = pool()
            .get_message_by_name("temporal.api.workflowservice.v1.RegisterNamespaceRequest")
            .expect("RegisterNamespaceRequest");
        let body = serde_json::json!({"namespace": "ns", "data": {"team": "payments"}});
        let message =
            decode_json_message(descriptor, &serde_json::to_vec(&body).expect("JSON"), true)
                .expect("decode");
        let encoded = encode_json_message(
            &message,
            JsonRepresentation {
                payload_shorthand: true,
                pretty: false,
            },
        )
        .expect("encode");
        assert_eq!(
            serde_json::from_slice::<Value>(&encoded).expect("JSON"),
            body
        );
    }

    #[test]
    fn representation_query_flags_override_accept() {
        assert_eq!(
            JsonRepresentation::outbound(
                Some("application/json"),
                Some("pretty&noPayloadShorthand")
            ),
            JsonRepresentation {
                payload_shorthand: false,
                pretty: true,
            }
        );
    }

    #[test]
    fn compact_and_pretty_success_json_have_temporal_formatting() {
        let descriptor = pool()
            .get_message_by_name("temporal.api.workflowservice.v1.DescribeNamespaceRequest")
            .expect("request");
        let field = descriptor.get_field_by_name("namespace").expect("field");
        let mut message = DynamicMessage::new(descriptor);
        message.set_field(&field, prost_reflect::Value::String("default".to_owned()));
        let compact = encode_json_message(
            &message,
            JsonRepresentation {
                payload_shorthand: false,
                pretty: false,
            },
        )
        .expect("compact");
        let pretty = encode_json_message(
            &message,
            JsonRepresentation {
                payload_shorthand: false,
                pretty: true,
            },
        )
        .expect("pretty");
        assert_eq!(compact, br#"{"namespace":"default"}"#);
        assert_eq!(pretty, b"{\n  \"namespace\": \"default\"\n}");
    }

    #[test]
    fn ineligible_payload_metadata_preserves_canonical_shape() {
        let descriptor = pool()
            .get_message_by_name("temporal.api.common.v1.Payload")
            .expect("Payload");
        let canonical = serde_json::json!({
            "metadata": {
                "encoding": STANDARD.encode("json/plain"),
                "codec": STANDARD.encode("operator-owned")
            },
            "data": STANDARD.encode("{\"value\":1}")
        });
        let message = decode_json_message(
            descriptor,
            &serde_json::to_vec(&canonical).expect("JSON"),
            true,
        )
        .expect("decode");
        let encoded = encode_json_message(&message, JsonRepresentation::default()).expect("encode");
        assert_eq!(
            serde_json::from_slice::<Value>(&encoded).expect("JSON"),
            canonical
        );
    }

    #[test]
    fn a_protobuf_message_type_that_is_not_utf8_keeps_the_canonical_shape() {
        let descriptor = pool()
            .get_message_by_name("temporal.api.common.v1.Payload")
            .expect("Payload");
        let wire = tokeira_proto::common::Payload {
            metadata: [
                ("encoding".to_owned(), b"json/protobuf".to_vec()),
                ("messageType".to_owned(), b"pkg.\xffMessage".to_vec()),
            ]
            .into(),
            data: b"{\"value\":1}".to_vec(),
            ..Default::default()
        };
        let message = DynamicMessage::decode(descriptor.clone(), wire.encode_to_vec().as_slice())
            .expect("payload");
        let encoded = encode_json_message(
            &message,
            JsonRepresentation {
                payload_shorthand: true,
                pretty: false,
            },
        )
        .expect("encode");
        assert_eq!(
            serde_json::from_slice::<Value>(&encoded).expect("JSON"),
            serde_json::json!({
                "metadata": {
                    "encoding": STANDARD.encode("json/protobuf"),
                    "messageType": STANDARD.encode(b"pkg.\xffMessage")
                },
                "data": STANDARD.encode("{\"value\":1}")
            })
        );
        let decoded = decode_json_message(descriptor, &encoded, true).expect("decode");
        assert_eq!(
            tokeira_proto::common::Payload::decode(decoded.encode_to_vec().as_slice())
                .expect("payload"),
            wire
        );
    }

    /// A payload in an encoding without a shorthand is written canonically, as
    /// v1.32.0 writes it, rather than failing the response; a list holding one
    /// is written as the canonical `Payloads` object.
    #[test]
    fn a_payload_in_an_encoding_without_a_shorthand_keeps_the_canonical_shape() {
        let shorthand = JsonRepresentation {
            payload_shorthand: true,
            pretty: false,
        };
        let payload = |metadata: &[(&str, &[u8])], data: &[u8]| tokeira_proto::common::Payload {
            metadata: metadata
                .iter()
                .map(|(key, value)| ((*key).to_owned(), value.to_vec()))
                .collect(),
            data: data.to_vec(),
            ..Default::default()
        };
        let descriptor = pool()
            .get_message_by_name("temporal.api.common.v1.Payload")
            .expect("Payload");
        for wire in [
            payload(
                &[
                    ("encoding", b"binary/protobuf"),
                    ("messageType", b"pkg.Msg"),
                ],
                b"\x08\x01",
            ),
            payload(&[("encoding", b"binary/encrypted")], b"sealed"),
            payload(&[("encoding", b"json/plain\xff")], b"1"),
        ] {
            let message =
                DynamicMessage::decode(descriptor.clone(), wire.encode_to_vec().as_slice())
                    .expect("payload");
            let encoded = encode_json_message(&message, shorthand).expect("encode");
            let json = serde_json::from_slice::<Value>(&encoded).expect("JSON");
            assert_eq!(json["data"], Value::String(STANDARD.encode(&wire.data)));
            for (key, value) in &wire.metadata {
                assert_eq!(json["metadata"][key], Value::String(STANDARD.encode(value)));
            }
            let decoded = decode_json_message(descriptor.clone(), &encoded, true).expect("decode");
            assert_eq!(
                tokeira_proto::common::Payload::decode(decoded.encode_to_vec().as_slice())
                    .expect("payload"),
                wire
            );
        }

        let descriptor = pool()
            .get_message_by_name("temporal.api.common.v1.Payloads")
            .expect("Payloads");
        let wire = tokeira_proto::common::Payloads {
            payloads: vec![
                payload(&[("encoding", b"json/plain")], b"1"),
                payload(&[("encoding", b"binary/plain")], b"abc"),
            ],
        };
        let message = DynamicMessage::decode(descriptor.clone(), wire.encode_to_vec().as_slice())
            .expect("payloads");
        let encoded = encode_json_message(&message, shorthand).expect("encode");
        let json = serde_json::from_slice::<Value>(&encoded).expect("JSON");
        assert!(json["payloads"].is_array(), "{json}");
        let decoded = decode_json_message(descriptor, &encoded, true).expect("decode");
        assert_eq!(
            tokeira_proto::common::Payloads::decode(decoded.encode_to_vec().as_slice())
                .expect("payloads"),
            wire
        );
    }

    fn wire_payload(metadata: &[(&str, &[u8])], data: &[u8]) -> tokeira_proto::common::Payload {
        tokeira_proto::common::Payload {
            metadata: metadata
                .iter()
                .map(|(key, value)| ((*key).to_owned(), value.to_vec()))
                .collect(),
            data: data.to_vec(),
            ..Default::default()
        }
    }

    fn shorthand_of(message_name: &str, wire: &[u8]) -> Result<Vec<u8>, HttpApiError> {
        let descriptor = pool()
            .get_message_by_name(message_name)
            .expect("descriptor");
        let message = DynamicMessage::decode(descriptor, wire).expect("message");
        encode_json_message(
            &message,
            JsonRepresentation {
                payload_shorthand: true,
                pretty: false,
            },
        )
    }

    // v1.32.0 writes a nil shorthand value as the canonical `binary/null`
    // payload: a `binary/null` payload whatever it holds, and `json/plain` data
    // `null`.
    #[test]
    fn binary_null_is_written_as_the_canonical_binary_null_payload() {
        for wire in [
            wire_payload(&[("encoding", b"binary/null")], b""),
            wire_payload(&[("encoding", b"binary/null"), ("other", b"x")], b"data"),
            wire_payload(&[("encoding", b"json/plain")], b"null"),
            wire_payload(&[("encoding", b"json/plain")], b" null "),
        ] {
            let encoded = shorthand_of(PAYLOAD, &wire.encode_to_vec()).expect("encode");
            assert_eq!(
                String::from_utf8(encoded).expect("UTF-8"),
                r#"{"metadata":{"encoding":"YmluYXJ5L251bGw="}}"#,
                "{wire:?}"
            );
        }
    }

    // A list with one member that has no shorthand is the canonical object, and
    // each member that has one is still written as shorthand.
    #[test]
    fn a_list_with_a_member_without_a_shorthand_writes_the_others_as_shorthand() {
        let wire = tokeira_proto::common::Payloads {
            payloads: vec![
                wire_payload(&[("encoding", b"json/plain")], b"1"),
                wire_payload(&[("encoding", b"binary/plain")], b"abc"),
                wire_payload(&[("encoding", b"binary/null")], b""),
            ],
        };
        let encoded = shorthand_of(PAYLOADS, &wire.encode_to_vec()).expect("encode");
        // Compared as JSON values: the order of a canonical payload's keys
        // follows serde_json's map, which this assertion doesn't pin.
        assert_eq!(
            serde_json::from_slice::<Value>(&encoded).expect("JSON"),
            serde_json::json!({"payloads": [
                1,
                {"metadata": {"encoding": "YmluYXJ5L3BsYWlu"}, "data": "YWJj"},
                {"metadata": {"encoding": "YmluYXJ5L251bGw="}}
            ]})
        );

        // After the member without a shorthand, a failing member names the
        // single payload, as v1.32.0 converts it on its own.
        let mut failing = wire.clone();
        failing.payloads[2] = wire_payload(&[("encoding", b"json/plain")], b"{oops}");
        let HttpApiError::PayloadShorthand(message) =
            shorthand_of(PAYLOADS, &failing.encode_to_vec()).expect_err("fails")
        else {
            panic!("not a shorthand failure");
        };
        assert_eq!(
            message,
            "MaybeMarshalProtoJSON impl for *common.Payload failed: invalid character 'o' looking for beginning of object key string"
        );
    }

    // The members of a canonical `Payloads` object are each read as shorthand.
    #[test]
    fn members_of_a_canonical_list_are_read_as_shorthand() {
        let descriptor = pool().get_message_by_name(PAYLOADS).expect("Payloads");
        let message =
            decode_json_message(descriptor, br#"{"payloads":[1,"two",{"a":1},null]}"#, true)
                .expect("decode");
        let payloads = tokeira_proto::common::Payloads::decode(message.encode_to_vec().as_slice())
            .expect("payloads");
        assert_eq!(
            payloads.payloads,
            vec![
                wire_payload(&[("encoding", b"json/plain")], b"1"),
                wire_payload(&[("encoding", b"json/plain")], br#""two""#),
                wire_payload(&[("encoding", b"json/plain")], br#"{"a":1}"#),
                wire_payload(&[("encoding", b"binary/null")], b""),
            ]
        );
    }

    // `json/protobuf` data `null` is written as `{}`, without the message type.
    #[test]
    fn json_protobuf_with_null_data_is_an_empty_object() {
        let wire = wire_payload(
            &[("encoding", b"json/protobuf"), ("messageType", b"pkg.Msg")],
            b"null",
        );
        let encoded = shorthand_of(PAYLOAD, &wire.encode_to_vec()).expect("encode");
        assert_eq!(encoded, b"{}");
    }

    // Data the shorthand can't be written from fails the response with
    // v1.32.0's message: the Go type of the message that failed and Go's JSON
    // error.
    #[test]
    fn data_without_a_shorthand_fails_with_go_text() {
        let protobuf = |data: &[u8]| {
            wire_payload(
                &[("encoding", b"json/protobuf"), ("messageType", b"pkg.Msg")],
                data,
            )
        };
        let plain = |data: &[u8]| wire_payload(&[("encoding", b"json/plain")], data);
        for (wire, error) in [
            (
                plain(b"not json"),
                "invalid character 'o' in literal null (expecting 'u')",
            ),
            (plain(b""), "unexpected end of JSON input"),
            (plain(b"[1,"), "unexpected end of JSON input"),
            (
                plain(b"1e400"),
                "json: cannot unmarshal number 1e400 into Go value of type float64",
            ),
            (
                protobuf(b"{oops}"),
                "invalid character 'o' looking for beginning of object key string",
            ),
            (protobuf(b""), "unexpected end of JSON input"),
            (
                protobuf(b"[1]"),
                "json: cannot unmarshal array into Go value of type map[string]interface {}",
            ),
            (
                protobuf(b"\"text\""),
                "json: cannot unmarshal string into Go value of type map[string]interface {}",
            ),
            (
                protobuf(b"7"),
                "json: cannot unmarshal number into Go value of type map[string]interface {}",
            ),
        ] {
            let failure = shorthand_of(PAYLOAD, &wire.encode_to_vec()).expect_err("fails");
            assert_eq!(
                failure,
                HttpApiError::PayloadShorthand(format!(
                    "MaybeMarshalProtoJSON impl for *common.Payload failed: {error}"
                ))
            );
            assert_eq!(failure.render_code(), 2);

            let list = tokeira_proto::common::Payloads {
                payloads: vec![plain(b"1"), wire],
            };
            assert_eq!(
                shorthand_of(PAYLOADS, &list.encode_to_vec()).expect_err("fails"),
                HttpApiError::PayloadShorthand(format!(
                    "MaybeMarshalProtoJSON impl for *common.Payloads failed: {error}"
                ))
            );
        }
    }

    proptest! {
        // Payload metadata crosses the HTTP API as base64, so every value
        // comes back byte for byte, UTF-8 or not.
        #[test]
        fn payload_metadata_round_trips_through_http_json(
            metadata in proptest::collection::btree_map(
                "[a-zA-Z]{1,8}",
                proptest::collection::vec(any::<u8>(), 0..12),
                0..4,
            ),
            data in proptest::collection::vec(any::<u8>(), 0..12),
        ) {
            let descriptor = pool()
                .get_message_by_name("temporal.api.common.v1.Payload")
                .expect("Payload");
            let wire = tokeira_proto::common::Payload { metadata, data, ..Default::default() };
            let message = DynamicMessage::decode(descriptor.clone(), wire.encode_to_vec().as_slice())
                .expect("payload");
            let encoded = encode_json_message(
                &message,
                JsonRepresentation { payload_shorthand: false, pretty: false },
            ).expect("encode");
            let json = serde_json::from_slice::<Value>(&encoded).expect("JSON");
            for (key, value) in &wire.metadata {
                prop_assert_eq!(&json["metadata"][key], &Value::String(STANDARD.encode(value)));
            }
            let decoded = decode_json_message(descriptor, &encoded, false).expect("decode");
            // Map entries may be encoded in any order, so the messages are compared.
            prop_assert_eq!(
                tokeira_proto::common::Payload::decode(decoded.encode_to_vec().as_slice())
                    .expect("payload"),
                wire
            );
        }
    }

    proptest! {
        // Feature: edge-http-api-gateway, Property 4
        #[test]
        fn dynamic_proto_json_preserves_wire_value(namespace in "[A-Za-z0-9_.-]{0,64}") {
            let descriptor = pool()
                .get_message_by_name("temporal.api.workflowservice.v1.DescribeNamespaceRequest")
                .expect("request");
            let field = descriptor.get_field_by_name("namespace").expect("field");
            let mut message = DynamicMessage::new(descriptor.clone());
            message.set_field(&field, prost_reflect::Value::String(namespace));
            let json = encode_json_message(
                &message,
                JsonRepresentation { payload_shorthand: false, pretty: false },
            ).expect("encode");
            let decoded = decode_json_message(descriptor, &json, false).expect("decode");
            prop_assert_eq!(decoded.encode_to_vec(), message.encode_to_vec());
        }

        // Feature: edge-http-api-gateway, Property 5
        #[test]
        fn eligible_json_plain_payload_shorthand_round_trips(
            value in prop_oneof![
                any::<bool>().prop_map(Value::Bool),
                any::<i32>().prop_map(|value| Value::from(i64::from(value))),
                "[A-Za-z0-9 _.-]{0,64}".prop_map(Value::String),
                Just(Value::Null),
            ]
        ) {
            let descriptor = pool()
                .get_message_by_name("temporal.api.common.v1.Payload")
                .expect("Payload");
            let bytes = serde_json::to_vec(&value).expect("JSON");
            let message = decode_json_message(descriptor, &bytes, true).expect("decode");
            let encoded = encode_json_message(
                &message,
                JsonRepresentation { payload_shorthand: true, pretty: false },
            ).expect("encode");
            // `null` reads as a `binary/null` payload, which is written back as
            // the canonical `binary/null` payload.
            let expected = if value.is_null() { binary_null() } else { value };
            prop_assert_eq!(serde_json::from_slice::<Value>(&encoded).expect("JSON"), expected);
        }
    }
}
