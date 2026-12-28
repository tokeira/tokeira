//! The Temporal Failure proto JSON carried by Nexus handlers. Outbound
//! delivery runs without the edge's HTTP API catalog. Decode the closed
//! failure oneof against temporal/api/failure/v1/message.proto, ignoring
//! unknown fields as in common/nexus/failure.go:198-207 @ v1.32.0.
//! A malformed known field must fail conversion before history is written.

use anyhow::{Context, Result, ensure};
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD},
};
use serde_json::Value;
use tokeira_proto::{
    common, enums,
    failure::{self, failure::FailureInfo},
};

// Proto JSON accepts both the proto field name and its lowerCamel spelling.
// Null has the same meaning as omission for these message types.
fn field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    value
        .get(name)
        .or_else(|| {
            let mut snake = String::new();
            for ch in name.chars() {
                if ch.is_ascii_uppercase() {
                    snake.push('_');
                }
                snake.push(ch.to_ascii_lowercase());
            }
            value.get(snake)
        })
        .filter(|v| !v.is_null())
}

fn string(value: &Value, name: &str) -> Result<String> {
    field(value, name).map_or(Ok(String::new()), |v| {
        Ok(v.as_str().context("invalid string")?.to_owned())
    })
}

fn boolean(value: &Value, name: &str) -> Result<bool> {
    field(value, name).map_or(Ok(false), |v| v.as_bool().context("invalid bool"))
}

fn int64(value: &Value, name: &str) -> Result<i64> {
    match field(value, name) {
        None => Ok(0),
        Some(Value::String(s)) => Ok(s.parse()?),
        Some(v) => v.as_i64().context("invalid int64"),
    }
}

fn enumeration<T: Into<i32>>(
    value: &Value,
    name: &str,
    parse: fn(&str) -> Option<T>,
) -> Result<i32> {
    match field(value, name) {
        None => Ok(0),
        Some(Value::String(s)) => Ok(parse(s).map(Into::into).unwrap_or_default()),
        Some(v) => Ok(v.as_i64().context("invalid enum")?.try_into()?),
    }
}

fn bytes(value: &Value) -> Result<Vec<u8>> {
    let input = value.as_str().context("invalid payload bytes")?;
    Ok(STANDARD
        .decode(input)
        .or_else(|_| STANDARD_NO_PAD.decode(input))
        .or_else(|_| URL_SAFE.decode(input))
        .or_else(|_| URL_SAFE_NO_PAD.decode(input))?)
}

fn repeated<T>(value: &Value, name: &str, parse: fn(&Value) -> Result<T>) -> Result<Vec<T>> {
    let Some(values) = field(value, name) else {
        return Ok(Vec::new());
    };
    values
        .as_array()
        .context("invalid repeated field")?
        .iter()
        .map(parse)
        .collect()
}

fn payload(value: &Value) -> Result<common::Payload> {
    ensure!(value.is_object(), "invalid payload");
    let mut result = common::Payload::default();
    if let Some(metadata) = field(value, "metadata") {
        for (k, v) in metadata.as_object().context("invalid payload metadata")? {
            result.metadata.insert(k.clone(), bytes(v)?);
        }
    }
    if let Some(data) = field(value, "data") {
        result.data = bytes(data)?;
    }
    result.external_payloads = repeated(value, "externalPayloads", |item| {
        ensure!(item.is_object(), "invalid external payload");
        Ok(common::payload::ExternalPayloadDetails {
            size_bytes: int64(item, "sizeBytes")?,
        })
    })?;
    Ok(result)
}

fn payloads(value: &Value, key: &str) -> Result<Option<common::Payloads>> {
    field(value, key)
        .map(|v| {
            ensure!(v.is_object(), "invalid payloads");
            Ok(common::Payloads {
                payloads: repeated(v, "payloads", payload)?,
            })
        })
        .transpose()
}

// Only a Temporal Failure uses DiscardUnknown. Handler attributes are a
// separate Payload with strict proto JSON decoding, including its nested
// messages (common/nexus/failure.go:198-204,251-259 @ v1.32.0 and
// temporal/api/common/v1/message.proto:33-43).
pub(super) fn handler_attributes(details: &Value) -> Result<Option<common::Payload>> {
    let encoded = string(details, "encodedAttributes")?;
    if encoded.is_empty() {
        return Ok(None);
    }
    let value: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(encoded)?)?;
    let fields = value.as_object().context("invalid handler attributes")?;
    ensure!(
        fields.keys().all(|k| matches!(
            k.as_str(),
            "metadata" | "data" | "externalPayloads" | "external_payloads"
        )) && !(fields.contains_key("externalPayloads")
            && fields.contains_key("external_payloads")),
        "unknown or duplicate handler attribute field"
    );
    if let Some(items) = field(&value, "externalPayloads").and_then(Value::as_array) {
        for item in items {
            let fields = item.as_object().context("invalid external payload")?;
            ensure!(
                fields.len() <= 1
                    && fields
                        .keys()
                        .all(|k| matches!(k.as_str(), "sizeBytes" | "size_bytes")),
                "unknown or duplicate external payload field"
            );
        }
    }
    payload(&value).map(Some)
}

fn duration(value: &Value) -> Result<prost_types::Duration> {
    let decoded: buffa_types::google::protobuf::Duration = serde_json::from_value(value.clone())?;
    Ok(prost_types::Duration {
        seconds: decoded.seconds,
        nanos: decoded.nanos,
    })
}

pub(super) fn decode(
    value: &Value,
    remaining: usize,
    replace_cause: bool,
) -> Result<failure::Failure> {
    let mut failure = decode_one(value)?;
    let mut current = &mut failure;
    let mut cause = field(value, "cause");
    let mut depth = 1;
    while let Some(node) = cause {
        // The proto must parse in full even when a Nexus cause replaces
        // its tail. Only retained messages count toward the decode limit
        // (common/nexus/failure.go:198-207,280-287 @ v1.32.0).
        let decoded = decode_one(node)?;
        if !replace_cause {
            ensure!(depth < remaining, "Nexus failure cause chain too deep");
            current = current.cause.insert(Box::new(decoded));
            depth += 1;
        }
        cause = field(node, "cause");
    }
    Ok(failure)
}

fn decode_one(value: &Value) -> Result<failure::Failure> {
    ensure!(value.is_object(), "invalid Temporal failure");
    let mut failure = failure::Failure {
        message: string(value, "message")?,
        source: string(value, "source")?,
        stack_trace: string(value, "stackTrace")?,
        encoded_attributes: field(value, "encodedAttributes").map(payload).transpose()?,
        cause: None,
        failure_info: None,
    };
    for name in [
        "applicationFailureInfo",
        "timeoutFailureInfo",
        "canceledFailureInfo",
        "terminatedFailureInfo",
        "serverFailureInfo",
        "resetWorkflowFailureInfo",
        "activityFailureInfo",
        "childWorkflowExecutionFailureInfo",
        "nexusOperationExecutionFailureInfo",
        "nexusHandlerFailureInfo",
    ] {
        let Some(info) = field(value, name) else {
            continue;
        };
        ensure!(
            info.is_object() && failure.failure_info.is_none(),
            "invalid failure oneof"
        );
        failure.failure_info = Some(match name {
            "applicationFailureInfo" => {
                FailureInfo::ApplicationFailureInfo(failure::ApplicationFailureInfo {
                    r#type: string(info, "type")?,
                    non_retryable: boolean(info, "nonRetryable")?,
                    details: payloads(info, "details")?,
                    next_retry_delay: field(info, "nextRetryDelay").map(duration).transpose()?,
                    category: enumeration(
                        info,
                        "category",
                        enums::ApplicationErrorCategory::from_str_name,
                    )?,
                })
            }
            "timeoutFailureInfo" => FailureInfo::TimeoutFailureInfo(failure::TimeoutFailureInfo {
                timeout_type: enumeration(info, "timeoutType", enums::TimeoutType::from_str_name)?,
                last_heartbeat_details: payloads(info, "lastHeartbeatDetails")?,
            }),
            "canceledFailureInfo" => {
                FailureInfo::CanceledFailureInfo(failure::CanceledFailureInfo {
                    identity: string(info, "identity")?,
                    details: payloads(info, "details")?,
                })
            }
            "terminatedFailureInfo" => {
                FailureInfo::TerminatedFailureInfo(failure::TerminatedFailureInfo {
                    identity: string(info, "identity")?,
                })
            }
            "serverFailureInfo" => FailureInfo::ServerFailureInfo(failure::ServerFailureInfo {
                non_retryable: boolean(info, "nonRetryable")?,
            }),
            "resetWorkflowFailureInfo" => {
                FailureInfo::ResetWorkflowFailureInfo(failure::ResetWorkflowFailureInfo {
                    last_heartbeat_details: payloads(info, "lastHeartbeatDetails")?,
                })
            }
            "activityFailureInfo" => {
                FailureInfo::ActivityFailureInfo(failure::ActivityFailureInfo {
                    scheduled_event_id: int64(info, "scheduledEventId")?,
                    started_event_id: int64(info, "startedEventId")?,
                    identity: string(info, "identity")?,
                    activity_id: string(info, "activityId")?,
                    activity_type: field(info, "activityType")
                        .map(|v| string(v, "name").map(|name| common::ActivityType { name }))
                        .transpose()?,
                    retry_state: enumeration(info, "retryState", enums::RetryState::from_str_name)?,
                })
            }
            "childWorkflowExecutionFailureInfo" => FailureInfo::ChildWorkflowExecutionFailureInfo(
                failure::ChildWorkflowExecutionFailureInfo {
                    namespace: string(info, "namespace")?,
                    workflow_execution: field(info, "workflowExecution")
                        .map(|v| -> Result<_> {
                            Ok(common::WorkflowExecution {
                                workflow_id: string(v, "workflowId")?,
                                run_id: string(v, "runId")?,
                            })
                        })
                        .transpose()?,
                    workflow_type: field(info, "workflowType")
                        .map(|v| string(v, "name").map(|name| common::WorkflowType { name }))
                        .transpose()?,
                    initiated_event_id: int64(info, "initiatedEventId")?,
                    started_event_id: int64(info, "startedEventId")?,
                    retry_state: enumeration(info, "retryState", enums::RetryState::from_str_name)?,
                },
            ),
            // Existing SDK failures can carry both the deprecated id and the token.
            #[allow(deprecated)]
            "nexusOperationExecutionFailureInfo" => {
                FailureInfo::NexusOperationExecutionFailureInfo(
                    failure::NexusOperationFailureInfo {
                        scheduled_event_id: int64(info, "scheduledEventId")?,
                        endpoint: string(info, "endpoint")?,
                        service: string(info, "service")?,
                        operation: string(info, "operation")?,
                        operation_id: string(info, "operationId")?,
                        operation_token: string(info, "operationToken")?,
                    },
                )
            }
            "nexusHandlerFailureInfo" => {
                FailureInfo::NexusHandlerFailureInfo(failure::NexusHandlerFailureInfo {
                    r#type: string(info, "type")?,
                    retry_behavior: enumeration(
                        info,
                        "retryBehavior",
                        enums::NexusHandlerErrorRetryBehavior::from_str_name,
                    )?,
                })
            }
            _ => unreachable!("only known failure variants are inspected"),
        });
    }
    Ok(failure)
}
