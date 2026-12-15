//! Opaque Nexus failure details use the SDK's JSON representation. Metadata
//! belongs to the SDK and sorts by key, but a handler owns the JSON inside
//! details, including object order and number spelling.

use anyhow::{Context, Result, ensure};
use serde::de::IgnoredAny;
use serde_json::{Deserializer, Value};

use tokeira_proto::public::temporal::api::nexus::v1 as nexus_v1;

use crate::{nexus::NexusHttpFailureBody, publisher::MAX_NEXUS_FAILURE_DEPTH};

impl NexusHttpFailureBody {
    // Preserve the handler's raw details only where they can appear in a
    // generic payload. Typed failures use the parsed fields for conversion.
    pub(super) fn from_http(bytes: &[u8]) -> Result<Self> {
        let mut body: Self = serde_json::from_slice(bytes)?;
        let mut raw = bytes;
        let mut node = &mut body;
        let mut opaque = false;
        loop {
            ensure!(
                raw.trim_ascii_start().starts_with(b"{"),
                "invalid Nexus failure"
            );
            opaque |= !matches!(
                node.metadata_value("type"),
                Some(
                    "nexus.HandlerError"
                        | "nexus.OperationError"
                        | "temporal.api.failure.v1.Failure"
                )
            ) && (node.details.is_some()
                || node.metadata.as_ref().is_some_and(|m| !m.is_empty()));
            if node.cause.is_none() && (!opaque || node.details.is_none()) {
                break;
            }
            let fields = raw_fields(raw)?;
            if opaque && let Some(details) = fields.details {
                node.raw_details = Some(std::str::from_utf8(details)?.to_owned());
            }
            let (Some(next), Some(bytes)) = (node.cause.as_deref_mut(), fields.cause) else {
                break;
            };
            node = next;
            raw = bytes;
        }
        Ok(body)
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
    pub fn from_worker(failure: &nexus_v1::Failure) -> Result<Self> {
        let mut body = Self::default();
        let mut current = &mut body;
        for (depth, node) in
            std::iter::successors(Some(failure), |f| f.cause.as_deref()).enumerate()
        {
            ensure!(
                depth < MAX_NEXUS_FAILURE_DEPTH,
                "Nexus failure cause chain too deep"
            );
            if depth != 0 {
                current = current.cause.insert(Box::default());
            }
            current.message.clone_from(&node.message);
            current.stack_trace.clone_from(&node.stack_trace);
            if !node.metadata.is_empty() {
                current.metadata = Some(node.metadata.clone());
            }
            if !node.details.is_empty() {
                current.details = Some(serde_json::from_slice(&node.details)?);
                current.raw_details = Some(std::str::from_utf8(&node.details)?.to_owned());
            }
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
        for node in std::iter::successors(Some(self), |node| node.cause.as_deref()) {
            match node.metadata_value("type") {
                Some("nexus.HandlerError") => {
                    node.handler_fields()?;
                }
                Some("nexus.OperationError") => {
                    node.operation_state()?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(crate) fn handler_fields(&self) -> Result<(&str, Option<bool>)> {
        let details = self
            .details
            .as_ref()
            .context("missing Nexus handler error")?;
        ensure!(
            details.is_object() || details.is_null(),
            "invalid Nexus handler error"
        );
        let kind = match &details["type"] {
            Value::Null => "",
            value => value.as_str().context("invalid Nexus handler type")?,
        };
        let retry = match &details["retryableOverride"] {
            Value::Null => None,
            value => Some(
                value
                    .as_bool()
                    .context("invalid Nexus handler retry override")?,
            ),
        };
        Ok((kind, retry))
    }

    pub(crate) fn operation_state(&self) -> Result<&str> {
        let details = self
            .details
            .as_ref()
            .context("missing Nexus operation error")?;
        ensure!(details.is_object(), "invalid Nexus operation error");
        match &details["state"] {
            Value::Null => Ok(""),
            value => value.as_str().context("invalid Nexus operation state"),
        }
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

#[derive(Default)]
struct RawFields<'a> {
    details: Option<&'a [u8]>,
    cause: Option<&'a [u8]>,
}

// The object is already validated. Ask serde_json for each value's byte
// boundary so escaped keys, strings and nested objects remain unambiguous.
fn raw_fields(bytes: &[u8]) -> Result<RawFields<'_>> {
    let mut rest = &bytes.trim_ascii_start()[1..];
    let mut fields = RawFields::default();
    while !rest.trim_ascii_start().starts_with(b"}") {
        let mut keys = Deserializer::from_slice(rest).into_iter::<String>();
        let key = keys.next().context("missing Nexus failure key")??;
        rest = rest[keys.byte_offset()..]
            .trim_ascii_start()
            .strip_prefix(b":")
            .context("missing Nexus failure value")?
            .trim_ascii_start();
        let mut values = Deserializer::from_slice(rest).into_iter::<IgnoredAny>();
        values.next().context("missing Nexus failure value")??;
        let (value, tail) = rest.split_at(values.byte_offset());
        match key.as_str() {
            "details" => fields.details = Some(value),
            "cause" => fields.cause = Some(value),
            _ => {}
        }
        rest = tail.trim_ascii_start();
        if let Some(next) = rest.strip_prefix(b",") {
            rest = next;
        }
    }
    Ok(fields)
}

// Go compacts raw values and escapes HTML and line separators without
// interpreting the contents (encoding/json/indent.go:51-85 and
// encoding/json/stream.go:264-278 in Go 1.26.8).
fn compact(raw: &str) -> String {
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
