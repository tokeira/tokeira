//! Opaque Nexus failure details use the SDK's JSON representation. Metadata
//! belongs to the SDK and sorts by key, but a handler owns the JSON inside
//! details, including object order and number spelling.

use anyhow::{Context, Result, ensure};
use prost::Message;
use serde::de::IgnoredAny;
use serde_json::{Deserializer, Value};

use tokeira_proto::{
    conversions::common::payload_to_failure, failure::Failure,
    public::temporal::api::nexus::v1 as nexus_v1,
};
use tokeira_types::Payload;

use crate::{nexus::NexusHttpFailureBody, publisher::MAX_NEXUS_FAILURE_DEPTH};

/// The worker has already received success from matching. Only errors
/// before history conversion count as failed calls at the originator.
#[derive(Debug, thiserror::Error)]
pub enum NexusWorkerFailureError {
    /// The frontend could not marshal nested JSON into a response.
    #[error("invalid JSON in Nexus worker failure")]
    Marshal,
    /// Matching returned a start with no outcome.
    #[error("empty outcome")]
    EmptyOutcome,
    /// The client received JSON but could not decode a typed error.
    #[error("{0}")]
    Client(String),
    /// History rejected a decoded response. Retry the task in place.
    #[error("{0}")]
    History(#[from] anyhow::Error),
}

impl NexusWorkerFailureError {
    /// Reconstruct the failure the client would have returned across HTTP.
    /// Only a handler response adds the unexpected-response prefix
    /// (common/nexus/nexusrpc/client.go:98-133,346-355,
    /// common/nexus/nexusrpc/server.go:172-176, service/frontend/nexus_handler.go:560-564
    /// and components/nexusoperations/executors.go:1062-1089 @ v1.32.0).
    /// History conversion errors pass through for the stop log because
    /// they do not represent a failed call.
    pub fn attempt_failure(self, handler: bool) -> Result<tokeira_proto::failure::Failure> {
        match self {
            Self::History(error) => Err(error),
            Self::Marshal => Ok(crate::publisher::handler_failure("INTERNAL", "")),
            Self::EmptyOutcome => Ok(crate::publisher::handler_failure(
                "INTERNAL",
                "empty outcome",
            )),
            Self::Client(message) => {
                let message = if handler {
                    format!("failed to convert Failure to error: {message}")
                } else {
                    message
                };
                Ok(crate::publisher::call_error_failure(message, false))
            }
        }
    }
}

/// A matched operation rejected the callback failure. The public
/// handler hides conversion details in its BAD_REQUEST response.
#[derive(Debug, thiserror::Error)]
#[error("bad request")]
pub struct InvalidNexusCompletion(#[source] anyhow::Error);

// This encoding exists only on the in-flight command. The lane replaces
// it with a wrapped protobuf failure before the kernel sees a live request.
const CALLBACK_JSON: &[u8] = b"json/nexus-completion";

/// Check the SDK's wire format before lookup. Keep the original bytes so
/// history can convert opaque details after it matches the operation
/// (common/nexus/nexusrpc/completion.go:257-291 and
/// service/frontend/nexus_completion_http_handler.go:328-351 @ v1.32.0).
pub fn admit_nexus_completion_failure(bytes: &[u8]) -> Result<Payload> {
    if crate::NexusCompletionFailureBody::decode(bytes).is_err() {
        let body = NexusHttpFailureBody::from_http(bytes)?;
        body.validate_error_types()?;
    }
    Ok(Payload {
        metadata: [("encoding".into(), CALLBACK_JSON.to_vec())].into(),
        data: bytes.to_vec(),
        external_payloads: Vec::new(),
    })
}

/// Convert an admitted callback for the matched operation. A cancellation
/// preserves an existing canceled failure and normalizes any other cause
/// (components/nexusoperations/completion.go:55-114,199-222 @ v1.32.0).
pub fn nexus_completion_cause(
    payload: &Payload,
    canceled: bool,
) -> Result<Failure, InvalidNexusCompletion> {
    fn decode(payload: &Payload) -> Result<Failure> {
        let local;
        let payload = if payload.metadata.get("encoding").map(Vec::as_slice) == Some(CALLBACK_JSON)
        {
            let Ok(body) = crate::NexusCompletionFailureBody::decode(&payload.data) else {
                let wire = NexusHttpFailureBody::from_http(&payload.data)?.into_operation_cause();
                return crate::nexus_failure_to_temporal(&wire);
            };
            local = body.failure;
            &local
        } else {
            payload
        };
        // Never let a proto that failed decoding pass as legacy text.
        let failure = if payload.metadata.get("encoding").map(Vec::as_slice)
            == Some(b"temporal/failure+proto")
        {
            Failure::decode(payload.data.as_slice())?
        } else {
            payload_to_failure(payload)
        };
        crate::validate_nexus_failure(&failure)?;
        Ok(failure)
    }
    let cause = decode(payload).map_err(InvalidNexusCompletion)?;
    Ok(if canceled {
        crate::normalize_nexus_cancellation(cause)
    } else {
        cause
    })
}

impl NexusHttpFailureBody {
    // Typed handler fields depend on member order and duplicates. Opaque
    // failures also preserve the original spelling for the history payload.
    pub(super) fn from_http(bytes: &[u8]) -> Result<Self> {
        let mut body: Self = serde_json::from_slice(bytes)?;
        // History never needs opaque bytes from an overlong chain. The
        // client still decodes typed errors at every depth before history
        // enforces its limit (common/nexus/nexusrpc/failure_converter.go:134-186
        // and common/nexus/nexusrpc/client.go:121-133,346-355 @ v1.32.0).
        let root = body.operation_cause();
        let limit = MAX_NEXUS_FAILURE_DEPTH + usize::from(root.is_handler());
        let fits = std::iter::successors(Some(root), |f| f.cause.as_deref())
            .nth(limit)
            .is_none();
        if fits
            || std::iter::successors(Some(&body), |f| f.cause.as_deref()).any(|node| {
                matches!(
                    node.metadata_value("type"),
                    Some("nexus.HandlerError" | "nexus.OperationError")
                )
            })
        {
            retain_raw_details(&mut body, bytes)?;
        }
        Ok(body)
    }

    fn operation_cause(&self) -> &Self {
        if self.metadata_value("type") == Some("nexus.OperationError")
            && self.metadata_value("unwrap-error") == Some("true")
        {
            return self.cause.as_deref().unwrap_or(self);
        }
        self
    }

    pub(crate) fn is_handler(&self) -> bool {
        match self.metadata_value("type") {
            Some("nexus.HandlerError") => true,
            Some("temporal.api.failure.v1.Failure") => {
                self.details.as_ref().is_some_and(|details| {
                    !details["nexusHandlerFailureInfo"].is_null()
                        || !details["nexus_handler_failure_info"].is_null()
                })
            }
            _ => false,
        }
    }

    /// Decode a callback before history conversion. The SDK validates even
    /// the transport wrapper (common/nexus/nexusrpc/completion.go:262-291
    /// @ v1.32.0), but that wrapper does not consume stored cause depth.
    pub fn from_completion(bytes: &[u8]) -> Result<Self> {
        let body = Self::from_http(bytes)?;
        body.validate_error_types()?;
        Ok(body.into_operation_cause())
    }

    pub(super) fn into_operation_cause(mut self) -> Self {
        // Only an OperationError can be the transport wrapper. Other
        // failures arrive as the cause of a synthetic wrapper that is
        // immediately removed (common/nexus/nexusrpc/client.go:357-374,
        // components/nexusoperations/completion.go:55-73 @ v1.32.0).
        if self.metadata_value("type") == Some("nexus.OperationError")
            && self.metadata_value("unwrap-error") == Some("true")
            && let Some(cause) = self.cause.take()
        {
            return *cause;
        }
        self
    }

    /// A worker supplies the SDK details directly as JSON bytes. Retain them
    /// even on typed descendants, since an opaque parent includes the entire
    /// suffix (common/nexus/failure.go:57-68,290-309 @ v1.32.0).
    pub fn from_worker(failure: &nexus_v1::Failure) -> Result<Self, NexusWorkerFailureError> {
        let mut body = Self::default();
        let mut current = &mut body;
        let mut typed = Ok(());
        let mut too_deep = false;
        for (depth, node) in
            std::iter::successors(Some(failure), |f| f.cause.as_deref()).enumerate()
        {
            let mut decoded = Self {
                metadata: (!node.metadata.is_empty()).then(|| node.metadata.clone()),
                ..Self::default()
            };
            if !node.details.is_empty() {
                decoded.details = Some(
                    serde_json::from_slice(&node.details)
                        .map_err(|_| NexusWorkerFailureError::Marshal)?,
                );
                decoded.raw_details = Some(
                    std::str::from_utf8(&node.details)
                        .map_err(|_| NexusWorkerFailureError::Marshal)?
                        .to_owned(),
                );
            }
            // A malformed JSON suffix prevents the frontend from sending
            // anything. Save the first client error until marshalling succeeds,
            // even past the depth we can retain for history
            // (common/nexus/nexusrpc/server.go:172-176 and
            // common/nexus/nexusrpc/failure_converter.go:134-186 @ v1.32.0).
            typed = typed.and_then(|()| decoded.validate_error_type());
            if depth > MAX_NEXUS_FAILURE_DEPTH {
                too_deep = true;
                continue;
            }
            if depth != 0 {
                current = current.cause.insert(Box::default());
            }
            decoded.message.clone_from(&node.message);
            decoded.stack_trace.clone_from(&node.stack_trace);
            *current = decoded;
        }
        typed.map_err(|error| NexusWorkerFailureError::Client(error.to_string()))?;
        if too_deep {
            return Err(anyhow::anyhow!("Nexus failure cause chain too deep").into());
        }
        Ok(body)
    }

    // The client first decodes the SDK types, even inside an untyped
    // cause. Malformed values at this stage become retryable call errors.
    // Encoded attributes are decoded later, when converting to history
    // (common/nexus/nexusrpc/failure_converter.go:134-186,
    // common/nexus/nexusrpc/client.go:120-133,346-355 and
    // common/nexus/failure.go:231-259 @ v1.32.0).
    pub(super) fn validate_error_types(&self) -> Result<()> {
        std::iter::successors(Some(self), |node| node.cause.as_deref())
            .try_for_each(Self::validate_error_type)
    }

    fn validate_error_type(&self) -> Result<()> {
        match self.metadata_value("type") {
            Some("nexus.HandlerError") => self.handler_fields().map(|_| ()),
            Some("nexus.OperationError") => self.operation_state().map(|_| ()),
            _ => Ok(()),
        }
    }

    // Go exposes the JSON type and the destination field in CallError
    // (encoding/json/decode.go:135-140 in Go 1.26.8 and
    // common/nexus/nexusrpc/failure_converter.go:27-44,137-165 @ v1.32.0).
    fn typed_fields(
        &self,
        name: &str,
        fields: &[&str],
        mut visit: impl FnMut(&str, &Value) -> Result<()>,
    ) -> Result<()> {
        let Some(details) = self.details.as_ref() else {
            anyhow::bail!("failed to deserialize {name}: unexpected end of JSON input");
        };
        ensure!(
            details.is_object() || details.is_null(),
            "failed to deserialize {name}: json: cannot unmarshal {} into Go value of type nexusrpc.serialized{name}",
            json_kind(details)
        );
        // Among these names only the s in state has a non-ASCII fold
        // (encoding/json/fold.go:22-49 and unicode/tables.go:9349-9356
        // in Go 1.26.8). Diagnostics use the canonical field name.
        let canonical = |key: &str| {
            fields.iter().copied().find(|&field| {
                key.eq_ignore_ascii_case(field)
                    || (field == "state"
                        && key
                            .strip_prefix('ſ')
                            .is_some_and(|tail| tail.eq_ignore_ascii_case("tate")))
            })
        };
        if let Some(mut rest) = self
            .raw_details
            .as_deref()
            .and_then(|json| json.as_bytes().trim_ascii_start().strip_prefix(b"{"))
        {
            // A Value map loses repeated members and their order. Go keeps
            // the first type error even when a later value is valid
            // (encoding/json/decode.go:248-252,666-703,737-738,767-770 in Go 1.26.8).
            while !rest.trim_ascii_start().starts_with(b"}") {
                rest = rest.trim_ascii_start();
                let key = take_key(&mut rest)?;
                let value = take_value(&mut rest)?;
                if let Some(field) = canonical(&key) {
                    visit(field, &serde_json::from_slice(value)?)?;
                }
                rest = rest.trim_ascii_start();
                if let Some(next) = rest.strip_prefix(b",") {
                    rest = next;
                }
            }
        } else if let Some(members) = details.as_object() {
            for (key, value) in members {
                if let Some(field) = canonical(key) {
                    visit(field, value)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn handler_fields(&self) -> Result<(String, Option<bool>)> {
        let mut kind = String::new();
        let mut retry = None;
        // A null clears only the *bool. It leaves strings unchanged
        // (common/nexus/nexusrpc/failure_converter.go:27-44,137-165
        // @ v1.32.0 and encoding/json/decode.go:897-908 in Go 1.26.8).
        self.typed_fields(
            "HandlerError",
            &["type", "retryableOverride"],
            |name, value| {
                if name == "type" && !value.is_null() {
                    kind = value
                        .as_str()
                        .ok_or_else(|| field_error("HandlerError", name, value, "string"))?
                        .to_owned();
                } else if name == "retryableOverride" {
                    retry = match value {
                        Value::Null => None,
                        Value::Bool(value) => Some(*value),
                        _ => return Err(field_error("HandlerError", name, value, "bool")),
                    };
                }
                Ok(())
            },
        )?;
        Ok((kind, retry))
    }

    pub(crate) fn operation_state(&self) -> Result<String> {
        let mut state = String::new();
        self.typed_fields("OperationError", &["state"], |name, value| {
            if !value.is_null() {
                state = value
                    .as_str()
                    .ok_or_else(|| field_error("OperationError", name, value, "string"))?
                    .to_owned();
            }
            Ok(())
        })?;
        Ok(state)
    }

    // Omit empty members and suppress only the outer text. The SDK keeps
    // the full cause in the JSON even though it is also a proto cause
    // (common/nexus/failure.go:280-316 @ v1.32.0 and nexus/api.go:15-26
    // in Nexus SDK Go v0.6.0).
    pub(crate) fn generic_details(&self) -> Result<Option<Vec<u8>>> {
        if self.metadata.as_ref().is_none_or(|m| m.is_empty()) && self.details.is_none() {
            return Ok(None);
        }
        let mut json = String::new();
        let mut levels = 0;
        for node in std::iter::successors(Some(self), |node| node.cause.as_deref()) {
            json.push('{');
            let mut member = |key: &str, value: &str| {
                if !json.ends_with('{') {
                    json.push(',');
                }
                json.push_str(key);
                json.push_str(value);
            };
            if levels != 0 && !node.message.is_empty() {
                member(r#""message":"#, &serde_json::to_string(&node.message)?);
            }
            if levels != 0 && !node.stack_trace.is_empty() {
                member(
                    r#""stackTrace":"#,
                    &serde_json::to_string(&node.stack_trace)?,
                );
            }
            if let Some(metadata) = node.metadata.as_ref().filter(|m| !m.is_empty()) {
                member(r#""metadata":"#, &serde_json::to_string(metadata)?);
            }
            if let Some(raw) = &node.raw_details {
                member(r#""details":"#, raw);
            } else if let Some(details) = &node.details {
                member(r#""details":"#, &serde_json::to_string(details)?);
            }
            if node.cause.is_some() {
                member(r#""cause":"#, "");
            }
            levels += 1;
        }
        json.extend(std::iter::repeat_n('}', levels));
        Ok(Some(compact(&json).into_bytes()))
    }
}

fn json_kind(value: &Value) -> &'static str {
    match value {
        Value::Number(_) => "number",
        Value::Bool(_) => "bool",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
        Value::String(_) => "string",
        Value::Null => "null",
    }
}

fn field_error(name: &str, field: &str, value: &Value, target: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "failed to deserialize {name}: json: cannot unmarshal {} into Go struct field serialized{name}.{field} of type {target}",
        json_kind(value)
    )
}

fn take_key(rest: &mut &[u8]) -> Result<String> {
    let mut keys = Deserializer::from_slice(rest).into_iter::<String>();
    let key = keys.next().context("missing Nexus failure key")??;
    *rest = rest[keys.byte_offset()..]
        .trim_ascii_start()
        .strip_prefix(b":")
        .context("missing Nexus failure value")?
        .trim_ascii_start();
    Ok(key)
}

fn take_value<'a>(rest: &mut &'a [u8]) -> Result<&'a [u8]> {
    let mut values = Deserializer::from_slice(rest).into_iter::<IgnoredAny>();
    values.next().context("missing Nexus failure value")??;
    let (value, tail) = rest.split_at(values.byte_offset());
    *rest = tail;
    Ok(value)
}

// Serde has validated the structure. Descend directly through cause keys,
// retaining the parent's index for details appearing *after* a cause. Each
// other value is skipped once, even if every ancestor precedes a large leaf.
fn retain_raw_details(body: &mut NexusHttpFailureBody, bytes: &[u8]) -> Result<()> {
    #[cfg(test)]
    RAW_SCANS.set(RAW_SCANS.get() + 1);
    let mut rest = bytes
        .trim_ascii_start()
        .strip_prefix(b"{")
        .context("invalid Nexus failure")?;
    let mut details = vec![None];
    let mut depth = 0;
    loop {
        rest = rest.trim_ascii_start();
        if let Some(tail) = rest.strip_prefix(b"}") {
            if depth == 0 {
                break;
            }
            depth -= 1;
            rest = tail;
        } else {
            let key = take_key(&mut rest)?;
            if key == "cause"
                && let Some(child) = rest.strip_prefix(b"{")
            {
                rest = child;
                depth += 1;
                details.push(None);
                continue;
            }
            let value = take_value(&mut rest)?;
            if key == "details" {
                details[depth] = Some(std::str::from_utf8(value)?.to_owned());
            }
        }
        rest = rest.trim_ascii_start();
        if let Some(next) = rest.strip_prefix(b",") {
            rest = next;
        }
    }
    let mut node = body;
    for value in details {
        node.raw_details = value;
        let Some(next) = node.cause.as_deref_mut() else {
            break;
        };
        node = next;
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    static RAW_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[test]
fn handler_type_errors_follow_wire_order_for_http_and_worker_replies() {
    for (raw, field) in [
        (
            r#"{"retryableOverride":1,"type":2}"#,
            "retryableOverride of type bool",
        ),
        (
            r#"{"RetryableOverride":1,"type":2}"#,
            "retryableOverride of type bool",
        ),
        (r#"{"Type":2}"#, "type of type string"),
        (r#"{"type":1,"type":"x"}"#, "type of type string"),
        (
            r#"{"type":"a","retryableOverride":1,"type":2}"#,
            "retryableOverride of type bool",
        ),
        (
            r#"{"retryableOverride":1,"retryableOverride":true}"#,
            "retryableOverride of type bool",
        ),
        (r#"{"type":2,"retryableOverride":1}"#, "type of type string"),
        (
            r#"{"x":{"type":1}, "retryable\u004fverride":1, "type":2}"#,
            "retryableOverride of type bool",
        ),
    ] {
        let message = format!(
            "failed to deserialize HandlerError: json: cannot unmarshal number into Go struct field serializedHandlerError.{field}"
        );
        let body = format!(r#"{{"metadata":{{"type":"nexus.HandlerError"}},"details":{raw}}}"#);
        let http = NexusHttpFailureBody::from_http(body.as_bytes()).unwrap();
        assert_eq!(
            admit_nexus_completion_failure(body.as_bytes())
                .unwrap_err()
                .to_string(),
            message
        );
        assert_eq!(
            http.validate_error_types().unwrap_err().to_string(),
            message
        );
        let worker = nexus_v1::Failure {
            metadata: [("type".into(), "nexus.HandlerError".into())].into(),
            details: raw.as_bytes().to_vec(),
            ..Default::default()
        };
        let error = NexusHttpFailureBody::from_worker(&worker).unwrap_err();
        assert!(matches!(error, NexusWorkerFailureError::Client(text) if text == message));
    }
}

#[test]
fn handler_fields_apply_valid_duplicates_in_order_with_go_null_semantics() {
    for (raw, kind, retry) in [
        (
            r#"{"type":"a","TyPE":"b","RETRYABLEOVERRIDE":false}"#,
            "b",
            Some(false),
        ),
        (
            r#"{"TYPE":"a","TYPE":null,"retryableOverride":false,"RetryableOverride":null}"#,
            "a",
            None,
        ),
        (
            r#"{"nested":[{"Type":2}],"t\u0059pe":"x","retryableOverride":true}"#,
            "x",
            Some(true),
        ),
    ] {
        let body = format!(r#"{{"metadata":{{"type":"nexus.HandlerError"}},"details":{raw}}}"#);
        let http = NexusHttpFailureBody::from_http(body.as_bytes()).unwrap();
        let worker = NexusHttpFailureBody::from_worker(&nexus_v1::Failure {
            metadata: [("type".into(), "nexus.HandlerError".into())].into(),
            details: raw.as_bytes().to_vec(),
            ..Default::default()
        })
        .unwrap();
        for parsed in [http, worker] {
            assert_eq!(parsed.handler_fields().unwrap(), (kind.to_owned(), retry));
        }
    }
}

#[test]
fn operation_state_follows_wire_order_for_http_and_worker_replies() {
    let mut headers = super::HeaderMap::new();
    headers.insert(
        "content-type",
        super::HeaderValue::from_static("application/json"),
    );
    let parse = |raw: &str| {
        let body = format!(r#"{{"metadata":{{"type":"nexus.OperationError"}},"details":{raw}}}"#);
        let http = super::start_response(
            reqwest::StatusCode::FAILED_DEPENDENCY,
            &headers,
            body.as_bytes(),
        );
        let worker = NexusHttpFailureBody::from_worker(&nexus_v1::Failure {
            metadata: [("type".into(), "nexus.OperationError".into())].into(),
            details: raw.as_bytes().to_vec(),
            ..Default::default()
        });
        (http, worker)
    };
    for raw in [
        r#"{"State":"canceled"}"#,
        r#"{"state":"failed","STATE":"canceled","state":null}"#,
        r#"{"nested":{"state":1},"\u017ftate":"canceled"}"#,
    ] {
        let (http, worker) = parse(raw);
        assert!(matches!(
            http.unwrap(),
            super::NexusStartResult::SyncCanceled { .. }
        ));
        assert_eq!(worker.unwrap().operation_state().unwrap(), "canceled");
    }
    for raw in [r#"{"State":1}"#, r#"{"state":1,"state":"failed"}"#] {
        let (http, worker) = parse(raw);
        let message = "failed to deserialize OperationError: json: cannot unmarshal number into Go struct field serializedOperationError.state of type string";
        assert_eq!(http.unwrap_err().to_string(), message);
        assert!(
            matches!(worker.unwrap_err(), NexusWorkerFailureError::Client(text) if text == message)
        );
    }
}

#[test]
fn deep_http_and_worker_errors_validate_typed_members_before_history_depth() {
    let mut headers = super::HeaderMap::new();
    headers.insert(
        "content-type",
        super::HeaderValue::from_static("application/json"),
    );
    let depth = MAX_NEXUS_FAILURE_DEPTH + 2;
    for (kind, raw, field) in [
        ("HandlerError", r#"{"type":1}"#, "type"),
        ("HandlerError", r#"{"type":1,"type":"x"}"#, "type"),
        ("OperationError", r#"{"state":1,"state":"failed"}"#, "state"),
    ] {
        for offset in [0, 1, depth] {
            let body = format!(
                r#"{}{{"metadata":{{"type":"nexus.{kind}"}},"details":{raw},"cause":{}{{}}}}"#,
                r#"{"cause":"#.repeat(offset),
                r#"{"cause":"#.repeat(depth - offset),
            ) + &"}".repeat(depth);
            let message = format!("serialized{kind}.{field} of type string");
            RAW_SCANS.set(0);
            let error = super::handler_response(
                reqwest::StatusCode::BAD_REQUEST,
                &headers,
                body.as_bytes(),
            )
            .unwrap_err();
            assert!(error.to_string().contains(&message), "{error}");
            assert_eq!(RAW_SCANS.get(), 1);
            assert!(
                admit_nexus_completion_failure(body.as_bytes())
                    .unwrap_err()
                    .to_string()
                    .contains(&message)
            );
            let mut worker = nexus_v1::Failure::default();
            let mut node = &mut worker;
            for index in 0..=depth {
                if index == offset {
                    node.metadata.insert("type".into(), format!("nexus.{kind}"));
                    node.details = raw.as_bytes().to_vec();
                }
                if index != depth {
                    node = node.cause.insert(Box::default());
                }
            }
            let error = NexusHttpFailureBody::from_worker(&worker).unwrap_err();
            assert!(
                matches!(&error, NexusWorkerFailureError::Client(text) if text.contains(&message))
            );
            let failure = error.attempt_failure(true).unwrap();
            assert!(matches!(
                failure.failure_info,
                Some(tokeira_proto::failure::failure::FailureInfo::ApplicationFailureInfo(info))
                    if info.r#type == "CallError" && !info.non_retryable
            ));
        }
    }
}

#[test]
fn deep_worker_marshal_errors_precede_client_and_history_errors() {
    let mut worker = nexus_v1::Failure::default();
    let mut node = &mut worker;
    for _ in 0..MAX_NEXUS_FAILURE_DEPTH + 2 {
        node = node.cause.insert(Box::default());
    }
    assert!(matches!(
        NexusHttpFailureBody::from_worker(&worker),
        Err(NexusWorkerFailureError::History(_))
    ));
    worker
        .metadata
        .insert("type".into(), "nexus.HandlerError".into());
    worker.details = br#"{"type":1}"#.to_vec();
    let mut node = &mut worker;
    while let Some(ref mut cause) = node.cause {
        node = cause;
    }
    node.details = b"{".to_vec();
    assert!(matches!(
        NexusHttpFailureBody::from_worker(&worker),
        Err(NexusWorkerFailureError::Marshal)
    ));
}

#[test]
fn depth_is_checked_before_the_single_raw_details_scan() {
    RAW_SCANS.set(0);
    for depth in [125, MAX_NEXUS_FAILURE_DEPTH + 1, MAX_NEXUS_FAILURE_DEPTH] {
        let bytes = format!(
            "{}{}{}",
            r#"{"cause":"#.repeat(depth - 1),
            r#"{"details":[1.00, "value"]}"#,
            r#","details":1e0}"#.repeat(depth - 1)
        );
        let body = NexusHttpFailureBody::from_http(bytes.as_bytes()).unwrap();
        if depth > MAX_NEXUS_FAILURE_DEPTH {
            assert_eq!(RAW_SCANS.get(), 0);
            assert!(crate::nexus_failure_to_temporal(&body).is_err());
        } else {
            assert_eq!(RAW_SCANS.get(), 1);
            assert_eq!(body.raw_details.as_deref(), Some("1e0"));
            let last = std::iter::successors(Some(&body), |n| n.cause.as_deref())
                .last()
                .unwrap();
            assert_eq!(last.raw_details.as_deref(), Some(r#"[1.00, "value"]"#));
        }
    }
}

// Go compacts raw values and escapes HTML and line separators without
// interpreting the contents (encoding/json/indent.go:51-85 and
// encoding/json/stream.go:264-278 in Go 1.26.8).
pub(super) fn compact(raw: &str) -> String {
    let mut json = String::with_capacity(raw.len());
    let mut quoted = false;
    let mut escaped = false;
    for ch in raw.chars() {
        match ch {
            _ if escaped => escaped = false,
            '"' => quoted = !quoted,
            '\\' => escaped = true,
            _ if !quoted && ch.is_ascii_whitespace() => continue,
            _ => {}
        }
        match ch {
            '&' => json.push_str("\\u0026"),
            '<' => json.push_str("\\u003c"),
            '>' => json.push_str("\\u003e"),
            '\u{2028}' => json.push_str("\\u2028"),
            '\u{2029}' => json.push_str("\\u2029"),
            _ => json.push(ch),
        }
    }
    json
}
