//! The body of a failed or canceled completion, byte for byte as v1.32.0 writes it.
//!
//! A Temporal failure travels as the `nexus.Failure` of the Nexus SDK. That type holds its
//! message and its stack trace, and `details` holds everything else as proto JSON
//! (`TemporalFailureToNexusFailureInPlace`, `common/nexus/failure.go:109-184 @ v1.32.0`,
//! and `Failure` in `nexus/api.go:15-26` of the Nexus SDK for Go v0.6.0).
//!
//! `details` repeats the causes below a failure, because v1.32.0 empties only the text of
//! the failure itself. So a body grows with the square of the number of causes, there as
//! here.
//!
//! The reader of these bodies is [`super::failure`].

use std::collections::BTreeMap;

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use serde::ser::{Error as _, Serialize, SerializeMap, Serializer};
use tokeira_proto::{
    common, conversions::common::payload_to_failure, enums, failure, failure::failure::FailureInfo,
};
use tokeira_types::Payload;

use super::{NEXUS_PAYLOAD_SIZE_LIMIT, failure::compact};
use crate::nexus::{NexusCompletionFailureBody, SYSTEM_CALLBACK_URL};

/// The body of a completion to `url` whose operation ended with `failure`.
///
/// Outside an upgrade it is what v1.32.0 posts. While 0.9.1 may still serve, a callback can
/// reach one of its nodes, which reads only [`NexusCompletionFailureBody`] and refuses
/// anything else for good. Until then:
///
/// - the system address gets that form alone. Only nodes of this cluster answer there, and
///   both releases read it.
/// - any other address gets both forms in one object. It may lead to this cluster too. A
///   receiver elsewhere finds v1.32.0's members and passes over the one it doesn't know, as
///   `encoding/json` does for v1.32.0 and the Nexus SDK for Go.
///
/// The earlier form takes up to four bytes for each byte of the failure, so both forms aren't
/// sent for good. What would pass the limit of both releases that way goes out as v1.32.0's
/// alone. If that passes the limit too, and the earlier form doesn't, the earlier one goes
/// out: v1.32.0's repeats a cause at each level above it, and the earlier one holds it once.
/// This is right as long as 0.9.1 may serve, and for good at the system address, since every
/// release reads the earlier form. Elsewhere only v1.32.0's is right after the upgrade.
///
/// `message` is the earlier form's own. No release reads it, but 0.9.1 requires it.
#[must_use]
pub fn completion_failure_body(
    message: &str,
    failure: &Payload,
    url: &str,
    upgrade_unfinished: bool,
) -> Vec<u8> {
    let decoded = payload_to_failure(failure);
    let write = |earlier: Option<&NexusCompletionFailureBody>| {
        // Strings, numbers and flags cannot fail to serialize.
        let json = serde_json::to_string(&NexusFailure {
            failure: &decoded,
            earlier,
        });
        compact(&json.unwrap_or_default()).into_bytes()
    };
    let earlier = NexusCompletionFailureBody {
        message: message.to_owned(),
        failure: failure.clone(),
    };
    let of_this_cluster = url == SYSTEM_CALLBACK_URL;
    if upgrade_unfinished {
        let body = if of_this_cluster {
            earlier.encode()
        } else {
            write(Some(&earlier))
        };
        if passes(&body) {
            return body;
        }
    }
    let body = write(None);
    if !passes(&body) && (upgrade_unfinished || of_this_cluster) {
        let earlier = earlier.encode();
        if passes(&earlier) {
            return earlier;
        }
    }
    body
}

fn passes(body: &[u8]) -> bool {
    body.len() <= NEXUS_PAYLOAD_SIZE_LIMIT
}

/// Whether this release takes a body of [`completion_failure_body`] and 0.9.1 would refuse it
/// for good, because it is v1.32.0's alone. 0.9.1 answers one over the limit with a 413, after
/// which it is sent again.
pub(crate) fn only_this_release_takes(body: &[u8]) -> bool {
    passes(body) && NexusCompletionFailureBody::decode(body).is_err()
}

/// The `type` in a `nexus.Failure`'s metadata, and its `details`, for a Temporal failure.
///
/// The message, the stack trace and the cause stand beside them.
#[must_use]
pub fn nexus_failure_details(failure: &failure::Failure) -> (&'static str, serde_json::Value) {
    let details = serde_json::to_value(Json(&Details(failure))).unwrap_or_default();
    (failure_type(failure), details)
}

/// A `nexus.Failure`, with the members in the order of the SDK's type.
struct NexusFailure<'a> {
    failure: &'a failure::Failure,
    /// The same failure in the form of 0.9.1, whose `message` must be there even if empty.
    earlier: Option<&'a NexusCompletionFailureBody>,
}

impl Serialize for NexusFailure<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self { failure, earlier } = self;
        let mut object = serializer.serialize_map(None)?;
        if earlier.is_some() || !failure.message.is_empty() {
            object.serialize_entry("message", &failure.message)?;
        }
        object.text("stackTrace", &failure.stack_trace)?;
        object.serialize_entry(
            "metadata",
            &BTreeMap::from([("type", failure_type(failure))]),
        )?;
        object.serialize_entry("details", &Json(&Details(failure)))?;
        if let Some(cause) = failure.cause.as_deref() {
            object.serialize_entry(
                "cause",
                &NexusFailure {
                    failure: cause,
                    earlier: None,
                },
            )?;
        }
        if let Some(earlier) = earlier {
            object.serialize_entry("failure", &earlier.failure_member())?;
        }
        object.end()
    }
}

fn handler_info(failure: &failure::Failure) -> Option<&failure::NexusHandlerFailureInfo> {
    match &failure.failure_info {
        Some(FailureInfo::NexusHandlerFailureInfo(info)) => Some(info),
        _ => None,
    }
}

fn failure_type(failure: &failure::Failure) -> &'static str {
    match handler_info(failure) {
        Some(_) => "nexus.HandlerError",
        None => "temporal.api.failure.v1.Failure",
    }
}

/// The `details` of a `nexus.Failure`.
struct Details<'a>(&'a failure::Failure);

impl Message for Details<'_> {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        let Some(info) = handler_info(self.0) else {
            return failure_fields(self.0, false, object);
        };
        // The SDK has a type of its own for a handler's error, which has no place for the
        // failure's source (`serializedHandlerError`, common/nexus/failure.go:86-91 @ v1.32.0).
        object.text("type", &info.r#type)?;
        match enums::NexusHandlerErrorRetryBehavior::try_from(info.retry_behavior) {
            Ok(enums::NexusHandlerErrorRetryBehavior::Retryable) => {
                object.flag("retryableOverride", Some(true))?;
            }
            Ok(enums::NexusHandlerErrorRetryBehavior::NonRetryable) => {
                object.flag("retryableOverride", Some(false))?;
            }
            _ => {}
        }
        if let Some(attributes) = &self.0.encoded_attributes {
            let json = serde_json::to_vec(&Json(attributes)).map_err(M::Error::custom)?;
            object.text("encodedAttributes", &URL_SAFE_NO_PAD.encode(json))?;
        }
        Ok(())
    }
}

/// A protobuf message that is written as proto JSON.
///
/// The fields stand in the order of their declaration. One without a value is left out, but
/// a message that is there without any of its own is `{}` (`encoding/protojson/encode.go`
/// in protobuf-go v1.36.11).
trait Message {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error>;
}

struct Json<'a, T>(&'a T);

impl<T: Message> Serialize for Json<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut object = serializer.serialize_map(None)?;
        self.0.fields(&mut object)?;
        object.end()
    }
}

/// How proto JSON writes the types of single values.
trait Fields: SerializeMap {
    fn text(&mut self, name: &'static str, value: &str) -> Result<(), Self::Error> {
        if value.is_empty() {
            return Ok(());
        }
        self.serialize_entry(name, value)
    }

    fn flag(&mut self, name: &'static str, value: Option<bool>) -> Result<(), Self::Error> {
        value.map_or(Ok(()), |value| self.serialize_entry(name, &value))
    }

    /// A 64-bit integer is a string, since JavaScript has no number for it.
    fn int64(&mut self, name: &'static str, value: i64) -> Result<(), Self::Error> {
        if value == 0 {
            return Ok(());
        }
        self.serialize_entry(name, &value.to_string())
    }

    /// A value that this release has no name for stays a number.
    fn enumeration(
        &mut self,
        name: &'static str,
        value: i32,
        text: Option<&'static str>,
    ) -> Result<(), Self::Error> {
        match text {
            _ if value == 0 => Ok(()),
            Some(text) => self.serialize_entry(name, text),
            None => self.serialize_entry(name, &value),
        }
    }

    fn message<T: Message>(
        &mut self,
        name: &'static str,
        value: Option<&T>,
    ) -> Result<(), Self::Error> {
        value.map_or(Ok(()), |value| self.serialize_entry(name, &Json(value)))
    }

    fn repeated<T: Message>(
        &mut self,
        name: &'static str,
        values: &[T],
    ) -> Result<(), Self::Error> {
        if values.is_empty() {
            return Ok(());
        }
        self.serialize_entry(name, &values.iter().map(Json).collect::<Vec<_>>())
    }
}

impl<M: SerializeMap> Fields for M {}

fn failure_fields<M: SerializeMap>(
    failure: &failure::Failure,
    with_text: bool,
    object: &mut M,
) -> Result<(), M::Error> {
    if with_text {
        object.text("message", &failure.message)?;
    }
    object.text("source", &failure.source)?;
    if with_text {
        object.text("stackTrace", &failure.stack_trace)?;
    }
    object.message("encodedAttributes", failure.encoded_attributes.as_ref())?;
    object.message("cause", failure.cause.as_deref())?;
    let Some(info) = &failure.failure_info else {
        return Ok(());
    };
    match info {
        FailureInfo::ApplicationFailureInfo(info) => {
            object.message("applicationFailureInfo", Some(info))
        }
        FailureInfo::TimeoutFailureInfo(info) => object.message("timeoutFailureInfo", Some(info)),
        FailureInfo::CanceledFailureInfo(info) => object.message("canceledFailureInfo", Some(info)),
        FailureInfo::TerminatedFailureInfo(info) => {
            object.message("terminatedFailureInfo", Some(info))
        }
        FailureInfo::ServerFailureInfo(info) => object.message("serverFailureInfo", Some(info)),
        FailureInfo::ResetWorkflowFailureInfo(info) => {
            object.message("resetWorkflowFailureInfo", Some(info))
        }
        FailureInfo::ActivityFailureInfo(info) => object.message("activityFailureInfo", Some(info)),
        FailureInfo::ChildWorkflowExecutionFailureInfo(info) => {
            object.message("childWorkflowExecutionFailureInfo", Some(info))
        }
        FailureInfo::NexusOperationExecutionFailureInfo(info) => {
            object.message("nexusOperationExecutionFailureInfo", Some(info))
        }
        FailureInfo::NexusHandlerFailureInfo(info) => {
            object.message("nexusHandlerFailureInfo", Some(info))
        }
    }
}

impl Message for failure::Failure {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        failure_fields(self, true, object)
    }
}

impl Message for common::Payload {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        if !self.metadata.is_empty() {
            let metadata = self
                .metadata
                .iter()
                .map(|(key, value)| (key, STANDARD.encode(value)));
            object.serialize_entry("metadata", &metadata.collect::<BTreeMap<_, _>>())?;
        }
        object.text("data", &STANDARD.encode(&self.data))?;
        object.repeated("externalPayloads", &self.external_payloads)
    }
}

impl Message for common::payload::ExternalPayloadDetails {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.int64("sizeBytes", self.size_bytes)
    }
}

impl Message for common::Payloads {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.repeated("payloads", &self.payloads)
    }
}

impl Message for common::ActivityType {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.text("name", &self.name)
    }
}

impl Message for common::WorkflowType {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.text("name", &self.name)
    }
}

impl Message for common::WorkflowExecution {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.text("workflowId", &self.workflow_id)?;
        object.text("runId", &self.run_id)
    }
}

impl Message for failure::ApplicationFailureInfo {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.text("type", &self.r#type)?;
        object.flag("nonRetryable", self.non_retryable.then_some(true))?;
        object.message("details", self.details.as_ref())?;
        if let Some(delay) = &self.next_retry_delay {
            object.text("nextRetryDelay", &duration(delay))?;
        }
        let category = enums::ApplicationErrorCategory::try_from(self.category);
        object.enumeration(
            "category",
            self.category,
            category.ok().map(|value| value.as_str_name()),
        )
    }
}

impl Message for failure::TimeoutFailureInfo {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        let kind = enums::TimeoutType::try_from(self.timeout_type);
        object.enumeration(
            "timeoutType",
            self.timeout_type,
            kind.ok().map(|value| value.as_str_name()),
        )?;
        object.message("lastHeartbeatDetails", self.last_heartbeat_details.as_ref())
    }
}

impl Message for failure::CanceledFailureInfo {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.message("details", self.details.as_ref())?;
        object.text("identity", &self.identity)
    }
}

impl Message for failure::TerminatedFailureInfo {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.text("identity", &self.identity)
    }
}

impl Message for failure::ServerFailureInfo {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.flag("nonRetryable", self.non_retryable.then_some(true))
    }
}

impl Message for failure::ResetWorkflowFailureInfo {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.message("lastHeartbeatDetails", self.last_heartbeat_details.as_ref())
    }
}

impl Message for failure::ActivityFailureInfo {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.int64("scheduledEventId", self.scheduled_event_id)?;
        object.int64("startedEventId", self.started_event_id)?;
        object.text("identity", &self.identity)?;
        object.message("activityType", self.activity_type.as_ref())?;
        object.text("activityId", &self.activity_id)?;
        retry_state(object, self.retry_state)
    }
}

impl Message for failure::ChildWorkflowExecutionFailureInfo {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.text("namespace", &self.namespace)?;
        object.message("workflowExecution", self.workflow_execution.as_ref())?;
        object.message("workflowType", self.workflow_type.as_ref())?;
        object.int64("initiatedEventId", self.initiated_event_id)?;
        object.int64("startedEventId", self.started_event_id)?;
        retry_state(object, self.retry_state)
    }
}

impl Message for failure::NexusOperationFailureInfo {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.int64("scheduledEventId", self.scheduled_event_id)?;
        object.text("endpoint", &self.endpoint)?;
        object.text("service", &self.service)?;
        object.text("operation", &self.operation)?;
        // Older SDKs still decode the deprecated operation ID.
        #[allow(deprecated)]
        object.text("operationId", &self.operation_id)?;
        object.text("operationToken", &self.operation_token)
    }
}

impl Message for failure::NexusHandlerFailureInfo {
    fn fields<M: SerializeMap>(&self, object: &mut M) -> Result<(), M::Error> {
        object.text("type", &self.r#type)?;
        let behavior = enums::NexusHandlerErrorRetryBehavior::try_from(self.retry_behavior);
        object.enumeration(
            "retryBehavior",
            self.retry_behavior,
            behavior.ok().map(|value| value.as_str_name()),
        )
    }
}

fn retry_state<M: SerializeMap>(object: &mut M, value: i32) -> Result<(), M::Error> {
    let state = enums::RetryState::try_from(value);
    object.enumeration(
        "retryState",
        value,
        state.ok().map(|value| value.as_str_name()),
    )
}

/// A duration in seconds, with 0, 3, 6 or 9 digits after the point (`marshalDuration`,
/// `encoding/protojson/well_known_types.go:579-609` in protobuf-go v1.36.11).
fn duration(value: &prost_types::Duration) -> String {
    let sign = if value.seconds < 0 || value.nanos < 0 {
        "-"
    } else {
        ""
    };
    let (seconds, nanos) = (value.seconds.unsigned_abs(), value.nanos.unsigned_abs());
    let text = format!("{sign}{seconds}.{nanos:09}");
    let text = text.strip_suffix("000").unwrap_or(&text);
    let text = text.strip_suffix("000").unwrap_or(text);
    format!("{}s", text.strip_suffix(".000").unwrap_or(text))
}

#[cfg(test)]
#[path = "failure_json_tests.rs"]
mod tests;
