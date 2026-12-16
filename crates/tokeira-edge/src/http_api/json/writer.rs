//! HTTP protobuf JSON output. Walk populated fields in declaration order so
//! floating-point values retain their wire precision and negative zero.
//! Payload data is opaque to the protobuf walk and has its own iterative writer.

use std::{collections::btree_map, io};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use prost_reflect::{DescriptorPool, DynamicMessage, Kind, MapKey, ReflectMessage, Value};

use super::{
    HttpApiError, JsonRepresentation, PAYLOAD, PAYLOADS, PROTO_TYPE_KEY, Shorthand,
    payload_shorthand, shorthand_failure,
};
use crate::http_api::go_json::{self, Node, Target};

// Two spaces per level make pretty output quadratic in nesting depth. A
// 20 KiB payload alone can require about 200 MB. Bound the entire rendered
// response, including every payload on a history page. The request limit
// cannot bound a response assembled from many earlier requests.
const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

/// Rendering borrows the message so canonical bytes remain available to gRPC.
pub(super) fn encode(
    message: &DynamicMessage,
    representation: JsonRepresentation,
) -> Result<Vec<u8>, HttpApiError> {
    encode_with_limit(message, representation, MAX_RESPONSE_BYTES)
}

/// The same byte budget covers the envelope and every nested value.
pub(super) fn encode_with_limit(
    message: &DynamicMessage,
    representation: JsonRepresentation,
    limit: usize,
) -> Result<Vec<u8>, HttpApiError> {
    let mut writer = Writer::new(representation, limit);
    writer.message(message, None)?;
    Ok(writer.bytes)
}

/// Status details take the same representation as successful responses
/// (service/frontend/http_api_server.go:303-307 @ v1.32.0). The public pool
/// contains the detail types but no descriptor for the status envelope.
pub(in crate::http_api) fn encode_status(
    pool: &DescriptorPool,
    code: i32,
    message: &str,
    details: &[prost_types::Any],
    representation: JsonRepresentation,
) -> Result<Vec<u8>, HttpApiError> {
    let mut writer = Writer::new(representation, MAX_RESPONSE_BYTES);
    writer.open(b'{')?;
    // Temporal leaves EmitDefaultValues off, so proto3 only visits populated
    // fields (service/frontend/protojson_marshaler.go:52-57 @ v1.32.0,
    // API v1.63.5 internal/protojson/json_marshal.go:196-215).
    if code != 0 {
        writer.name("code")?;
        writer.scalar(&code)?;
    }
    if !message.is_empty() {
        writer.name("message")?;
        writer.scalar(message)?;
    }
    if !details.is_empty() {
        writer.name("details")?;
        writer.open(b'[')?;
        for detail in details {
            writer.item()?;
            writer.any(pool, &detail.type_url, &detail.value)?;
        }
        writer.close(b']')?;
    }
    writer.close(b'}')?;
    Ok(writer.bytes)
}

struct Writer {
    bytes: Vec<u8>,
    limit: usize,
    depth: usize,
    representation: JsonRepresentation,
}

// Stream escaped strings into the same bounded buffer. A single input byte
// can expand into a six-byte JSON escape, so checking input lengths cannot
// enforce the limit.
impl io::Write for Writer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.append(bytes).map_err(io::Error::other)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Writer {
    fn new(representation: JsonRepresentation, limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
            depth: 0,
            representation,
        }
    }

    fn ensure_space(&self, count: usize) -> Result<(), HttpApiError> {
        if count > self.limit - self.bytes.len() {
            return Err(HttpApiError::ResponseTooLarge(self.limit));
        }
        Ok(())
    }

    fn append(&mut self, bytes: &[u8]) -> Result<(), HttpApiError> {
        self.ensure_space(bytes.len())?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn scalar(&mut self, value: &(impl serde::Serialize + ?Sized)) -> Result<(), HttpApiError> {
        serde_json::to_writer(&mut *self, value).map_err(|error| {
            if error.is_io() {
                HttpApiError::ResponseTooLarge(self.limit)
            } else {
                HttpApiError::InvalidGrpcResponse(error.to_string())
            }
        })
    }

    fn open(&mut self, delimiter: u8) -> Result<(), HttpApiError> {
        self.append(&[delimiter])?;
        self.depth += 1;
        Ok(())
    }

    fn indent(&mut self) -> Result<(), HttpApiError> {
        if self.representation.pretty {
            let spaces = self.depth * 2;
            self.ensure_space(1 + spaces)?;
            self.bytes.push(b'\n');
            self.bytes.resize(self.bytes.len() + spaces, b' ');
        }
        Ok(())
    }

    fn empty(&self) -> bool {
        matches!(self.bytes.last(), Some(b'{' | b'['))
    }

    fn item(&mut self) -> Result<(), HttpApiError> {
        if !self.empty() {
            self.append(b",")?;
        }
        self.indent()
    }

    fn name(&mut self, name: &str) -> Result<(), HttpApiError> {
        self.item()?;
        self.scalar(name)?;
        self.append(if self.representation.pretty {
            b": "
        } else {
            b":"
        })
    }

    fn close(&mut self, delimiter: u8) -> Result<(), HttpApiError> {
        self.depth -= 1;
        if !self.empty() {
            self.indent()?;
        }
        self.append(&[delimiter])
    }

    fn any(&mut self, pool: &DescriptorPool, url: &str, data: &[u8]) -> Result<(), HttpApiError> {
        // An empty Any has no embedded type to resolve. With a value present,
        // a missing URL is a marshal error just like an unknown type
        // (internal/protojson/well_known_types.go:106-140 @ v1.32.0, API v1.63.5).
        if url.is_empty() && data.is_empty() {
            return self.append(b"{}");
        }
        // Each nested Any starts a new wire decoder. Don't let these resets
        // bypass prost 0.14's recursion limit (src/lib.rs:30) on our stack.
        const PROST_RECURSION_LIMIT: usize = 100;
        if self.depth >= PROST_RECURSION_LIMIT {
            return Err(HttpApiError::InvalidGrpcResponse(
                "nested Any exceeds protobuf recursion limit".into(),
            ));
        }
        let name = url.rsplit('/').next().unwrap_or_default();
        let descriptor = pool.get_message_by_name(name).ok_or_else(|| {
            HttpApiError::Descriptor(format!("unknown status detail type {name}"))
        })?;
        let message = DynamicMessage::decode(descriptor, data)
            .map_err(|error| HttpApiError::InvalidGrpcResponse(error.to_string()))?;
        self.message(&message, Some(url))
    }

    // The wire decoder bounds message nesting. Payload data has its own
    // 10,000-container limit and never enters this recursive walk.
    fn message(
        &mut self,
        message: &DynamicMessage,
        type_url: Option<&str>,
    ) -> Result<(), HttpApiError> {
        let descriptor = message.descriptor();
        let name = descriptor.full_name();
        if self.representation.payload_shorthand {
            match name {
                PAYLOAD => {
                    if let Some(form) = payload_shorthand(message) {
                        return self.payload(message, form, "Payload");
                    }
                }
                PAYLOADS => return self.payloads(message, type_url),
                _ => {}
            }
        }
        // In an Any, well-known types put their custom representation
        // under "value". Ordinary messages share an object with "@type"
        // (internal/protojson/well_known_types.go:142-162,387-391 and
        // internal/protojson/json_marshal.go:180-215 @ v1.32.0, API v1.63.5).
        if name.starts_with("google.protobuf.") {
            if let Some(url) = type_url {
                self.open(b'{')?;
                self.name("@type")?;
                self.scalar(url)?;
                self.name("value")?;
            }
            match name {
                "google.protobuf.Any" => {
                    let url = message.get_field_by_name("type_url").expect("Any.type_url");
                    let data = message.get_field_by_name("value").expect("Any.value");
                    self.any(
                        descriptor.parent_pool(),
                        url.as_str().expect("type URL"),
                        data.as_bytes().expect("Any bytes"),
                    )?;
                }
                "google.protobuf.FloatValue" | "google.protobuf.DoubleValue" => {
                    let field = descriptor
                        .get_field_by_name("value")
                        .expect("wrapper value");
                    self.value(&message.get_field(&field), &field.kind())?;
                }
                _ => self.scalar(message)?,
            }
            if type_url.is_some() {
                self.close(b'}')?;
            }
            return Ok(());
        }
        self.fields(message, type_url)
    }

    fn fields(
        &mut self,
        message: &DynamicMessage,
        type_url: Option<&str>,
    ) -> Result<(), HttpApiError> {
        let descriptor = message.descriptor();
        self.open(b'{')?;
        if let Some(url) = type_url {
            self.name("@type")?;
            self.scalar(url)?;
        }
        // Field numbers can be out of declaration order, e.g. Failure's
        // encoded_attributes (20) precedes cause (4). IndexNameFieldOrder
        // compares declaration indices (internal/protojson/order/order.go:51-62
        // and internal/protojson/json_marshal.go:215-229 @ v1.32.0).
        for declaration in &descriptor.descriptor_proto().field {
            let field = descriptor
                .get_field_by_name(declaration.name())
                .expect("field from this descriptor");
            let kind = field.kind();
            // Prost considers either sign of zero equal to the default. Go
            // also tests the sign bit (google.golang.org/protobuf v1.36.11,
            // internal/impl/message_reflect_field.go:295-296 @ v1.32.0).
            if !message.has_field(&field) {
                let negative_zero = match kind {
                    Kind::Float => message
                        .get_field(&field)
                        .as_f32()
                        .is_some_and(f32::is_sign_negative),
                    Kind::Double => message
                        .get_field(&field)
                        .as_f64()
                        .is_some_and(f64::is_sign_negative),
                    _ => false,
                };
                if !negative_zero {
                    continue;
                }
            }
            self.name(field.json_name())?;
            self.value(&message.get_field(&field), &kind)?;
        }
        self.close(b'}')
    }

    // Width determines both the decimal digits and the exponent cutoffs
    // (internal/protojson/json_marshal.go:252-300 and internal/protojson/json/encode.go:147-175
    // @ v1.32.0, API v1.63.5). Widening a float before formatting exposes
    // digits that were never significant in the original field.
    fn value(&mut self, value: &Value, kind: &Kind) -> Result<(), HttpApiError> {
        match value {
            Value::F32(n) => self.append(float32_text(*n).as_bytes()),
            Value::F64(n) => self.append(float_text(*n).as_bytes()),
            Value::Message(message) => self.message(message, None),
            Value::List(items) => {
                self.open(b'[')?;
                for item in items {
                    self.item()?;
                    self.value(item, kind)?;
                }
                self.close(b']')
            }
            Value::Map(fields) => {
                let entry = kind.as_message().expect("map entry descriptor");
                let kind = entry.map_entry_value_field().kind();
                let mut entries: Vec<_> = fields.iter().collect();
                // Sort typed keys before stringification so 2 precedes 10
                // (internal/protojson/json_marshal.go:320-335 and
                // internal/protojson/order/order.go:73-89 @ v1.32.0).
                entries.sort_unstable_by_key(|(key, _)| *key);
                self.open(b'{')?;
                for (key, value) in entries {
                    match key {
                        MapKey::String(key) => self.name(key)?,
                        MapKey::Bool(key) => self.name(&key.to_string())?,
                        MapKey::I32(key) => self.name(&key.to_string())?,
                        MapKey::I64(key) => self.name(&key.to_string())?,
                        MapKey::U32(key) => self.name(&key.to_string())?,
                        MapKey::U64(key) => self.name(&key.to_string())?,
                    }
                    self.value(value, &kind)?;
                }
                self.close(b'}')
            }
            Value::Bool(b) => self.scalar(b),
            Value::String(s) => self.scalar(s),
            Value::I32(n) => self.scalar(n),
            Value::U32(n) => self.scalar(n),
            Value::I64(n) => self.scalar(&n.to_string()),
            Value::U64(n) => self.scalar(&n.to_string()),
            Value::EnumNumber(n) => {
                let descriptor = kind.as_enum().expect("enum descriptor");
                if let Some(value) = descriptor.get_value(*n) {
                    self.scalar(value.name())
                } else {
                    self.scalar(n)
                }
            }
            Value::Bytes(data) => {
                let len = base64::encoded_len(data.len(), true).expect("protobuf bytes fit base64");
                self.ensure_space(len + 2)?;
                self.bytes.push(b'"');
                let start = self.bytes.len();
                self.bytes.resize(start + len, 0);
                STANDARD
                    .encode_slice(data, &mut self.bytes[start..])
                    .expect("exact base64 length");
                self.bytes.push(b'"');
                Ok(())
            }
        }
    }

    fn payloads(
        &mut self,
        message: &DynamicMessage,
        type_url: Option<&str>,
    ) -> Result<(), HttpApiError> {
        let value = message
            .get_field_by_name("payloads")
            .expect("Payloads.payloads");
        let members = value.as_list().expect("repeated Payload");
        let members = members
            .iter()
            .map(|member| member.as_message().expect("Payload"));
        let fallback = members
            .clone()
            .position(|member| payload_shorthand(member).is_none());
        if fallback.is_some() {
            self.open(b'{')?;
            if let Some(url) = type_url {
                self.name("@type")?;
                self.scalar(url)?;
            }
            self.name("payloads")?;
        }
        self.open(b'[')?;
        for (i, member) in members.enumerate() {
            self.item()?;
            // An ineligible member ends the list-level attempt. Errors before
            // it name Payloads, errors after it name Payload
            // (internal/temporalcommonv1/payload_json.go:244-262,324-329 @ v1.32.0).
            if let Some(form) = payload_shorthand(member) {
                let owner = if fallback.is_some_and(|first| i > first) {
                    "Payload"
                } else {
                    "Payloads"
                };
                self.payload(member, form, owner)?;
            } else {
                self.fields(member, None)?;
            }
        }
        self.close(b']')?;
        if fallback.is_some() {
            self.close(b'}')?;
        }
        Ok(())
    }

    fn binary_null(&mut self) -> Result<(), HttpApiError> {
        self.open(b'{')?;
        self.name("metadata")?;
        self.open(b'{')?;
        self.name("encoding")?;
        self.scalar(&STANDARD.encode(b"binary/null"))?;
        self.close(b'}')?;
        self.close(b'}')
    }

    fn payload(
        &mut self,
        value: &DynamicMessage,
        form: Shorthand,
        owner: &str,
    ) -> Result<(), HttpApiError> {
        let target = match form {
            Shorthand::BinaryNull => return self.binary_null(),
            Shorthand::Plain => Target::Any,
            Shorthand::Protobuf(_) => Target::Object,
        };
        let data = value.get_field_by_name("data").expect("Payload.data");
        let mut nodes = go_json::decode(data.as_bytes().expect("payload bytes"), target)
            .map_err(|error| shorthand_failure(owner, &error))?;
        // A nil interface becomes binary/null, a nil map becomes {}, and an
        // empty array reaches marshalValue as an array and becomes JSON null
        // (internal/temporalcommonv1/payload_json.go:150-178,204-221,351-381
        // @ v1.32.0). Sort the injected type with the decoded keys.
        let index = nodes.len();
        match &mut nodes[0] {
            Node::Null if target == Target::Any => return self.binary_null(),
            Node::Null => nodes[0] = Node::Object(Default::default()),
            Node::Object(fields) => {
                if let Shorthand::Protobuf(name) = form {
                    fields.insert(PROTO_TYPE_KEY.to_owned(), index);
                    nodes.push(Node::Text(name));
                }
            }
            _ => {}
        }
        self.data(&nodes)
    }

    fn data(&mut self, nodes: &[Node]) -> Result<(), HttpApiError> {
        // One cursor per open container, bounded by the scanner. Neither a
        // wide list nor deeply nested data adds calls to the worker stack.
        enum Cursor<'a> {
            Array(std::slice::Iter<'a, usize>),
            Object(btree_map::Iter<'a, String, usize>),
        }

        let mut stack = Vec::new();
        let mut index = 0;
        loop {
            match &nodes[index] {
                Node::Null => self.scalar(&())?,
                Node::Bool(b) => self.scalar(b)?,
                Node::Number(number) => self.append(float_text(*number).as_bytes())?,
                Node::Text(text) => self.scalar(text)?,
                Node::Array(items) if items.is_empty() => self.scalar(&())?,
                Node::Array(items) => {
                    self.open(b'[')?;
                    stack.push(Cursor::Array(items.iter()));
                }
                Node::Object(fields) => {
                    self.open(b'{')?;
                    stack.push(Cursor::Object(fields.iter()));
                }
            }
            loop {
                let delimiter = match stack.last_mut() {
                    None => return Ok(()),
                    Some(Cursor::Array(items)) => {
                        if let Some(&next) = items.next() {
                            self.item()?;
                            index = next;
                            break;
                        }
                        b']'
                    }
                    Some(Cursor::Object(fields)) => {
                        if let Some((key, &next)) = fields.next() {
                            self.name(key)?;
                            index = next;
                            break;
                        }
                        b'}'
                    }
                };
                self.close(delimiter)?;
                stack.pop();
            }
        }
    }
}

fn float32_text(number: f32) -> String {
    decimal(
        number,
        number != 0.0 && !(1e-6..1e21).contains(&number.abs()),
    )
}

fn float_text(number: f64) -> String {
    decimal(
        number,
        number != 0.0 && !(1e-6..1e21).contains(&number.abs()),
    )
}

// Use serde_json's shortest, ties-to-even digits and place the decimal point
// as appendFloat does (internal/protojson/json/encode.go:147-175 @ v1.32.0,
// Go 1.26.8 internal/strconv/ftoa.go:128-148 and ftoadbox.go:89-101,160-170).
// Rust's Display can choose the other shortest decimal at exact midpoints.
fn decimal(value: impl serde::Serialize + Copy + Into<f64>, scientific: bool) -> String {
    let number = value.into();
    if number.is_nan() {
        return r#""NaN""#.into();
    }
    if number.is_infinite() {
        return if number.is_sign_negative() {
            r#""-Infinity""#
        } else {
            r#""Infinity""#
        }
        .into();
    }
    let mut text = serde_json::to_string(&value).expect("finite float");
    let Some((mantissa, exponent)) = text.split_once('e') else {
        if text.ends_with(".0") {
            text.truncate(text.len() - 2);
        }
        return text;
    };
    let exponent = exponent.parse::<i32>().expect("decimal exponent");
    if scientific {
        return format!("{mantissa}e{exponent:+}");
    }
    let sign = if number.is_sign_negative() { "-" } else { "" };
    let digits = mantissa.trim_start_matches('-').replace('.', "");
    if exponent < 0 {
        return format!("{sign}0.{}{digits}", "0".repeat((-exponent - 1) as usize));
    }
    let point = exponent as usize + 1;
    if point >= digits.len() {
        format!("{sign}{digits}{}", "0".repeat(point - digits.len()))
    } else {
        format!("{sign}{}.{}", &digits[..point], &digits[point..])
    }
}
