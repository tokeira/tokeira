//! Read application/x-temporal-payload as Payload.Unmarshal does in
//! common/nexus/payload_serializer.go:58-63 @ v1.32.0. The wire shape is
//! temporal/api/common/v1/message.proto:33-44. A known field with another
//! wire type is unknown, including inside a map entry or external reference
//! (protobuf-go v1.36.11 internal/impl/decode.go:136-230,
//! codec_map.go:115-170 and codec_gen.go:5410-5413).

use self::DecodeError::Wire;
use tokeira_proto::common::{Payload, payload::ExternalPayloadDetails};

/// Keep the two diagnostics distinct for synchronous retry failures
/// (common/persistence/serialization/serializer.go:362-364 @ v1.32.0).
#[derive(Debug, thiserror::Error)]
pub(super) enum DecodeError {
    #[error("proto: cannot parse invalid wire-format data")]
    Wire,
    #[error("string field contains invalid UTF-8")]
    Utf8,
}

/// Decode the known fields of a body already checked against the raw limit.
pub(super) fn decode(mut input: &[u8]) -> Result<Payload, DecodeError> {
    let mut payload = Payload::default();
    while let Some((number, value)) = next_field(&mut input)? {
        match (number, value) {
            (1, Value::Bytes(entry)) => {
                let (key, value) = metadata(entry)?;
                payload.metadata.insert(key.to_owned(), value.to_vec());
            }
            (2, Value::Bytes(data)) => payload.data = data.to_vec(),
            (3, Value::Bytes(reference)) => payload.external_payloads.push(external(reference)?),
            _ => {}
        }
    }
    Ok(payload)
}

fn metadata(mut input: &[u8]) -> Result<(&str, &[u8]), DecodeError> {
    let mut key = "";
    let mut value = &[][..];
    while let Some(field) = next_field(&mut input)? {
        match field {
            // Validate every occurrence even if the entry repeats its key
            // (protobuf-go v1.36.11 internal/impl/codec_gen.go:5052-5064).
            (1, Value::Bytes(bytes)) => {
                key = str::from_utf8(bytes).map_err(|_| DecodeError::Utf8)?;
            }
            (2, Value::Bytes(bytes)) => value = bytes,
            _ => {}
        }
    }
    Ok((key, value))
}

fn external(mut input: &[u8]) -> Result<ExternalPayloadDetails, DecodeError> {
    let mut reference = ExternalPayloadDetails::default();
    while let Some(field) = next_field(&mut input)? {
        if let (1, Value::Varint(size)) = field {
            reference.size_bytes = size as i64;
        }
    }
    Ok(reference)
}

enum Value<'a> {
    Varint(u64),
    Bytes(&'a [u8]),
}

// Only varints and bytes have meaning here. Check the framing of all
// other fields but never interpret a group's contents as payload fields.
fn next_field<'a>(input: &mut &'a [u8]) -> Result<Option<(u32, Value<'a>)>, DecodeError> {
    let mut groups = Vec::new();
    while !input.is_empty() {
        let tag = varint(input)?;
        let number = u32::try_from(tag >> 3).map_err(|_| Wire)?;
        // ConsumeTag allows the wider MessageSet range inside unknown
        // groups. Ordinary messages and map entries check MaxValidNumber
        // (protobuf-go v1.36.11 encoding/protowire/wire.go:23-28,168-177,525-530).
        let max = if groups.is_empty() {
            (1 << 29) - 1
        } else {
            i32::MAX as u32
        };
        if number == 0 || number > max {
            return Err(Wire);
        }
        let value = match tag & 7 {
            0 => Value::Varint(varint(input)?),
            1 | 5 => {
                take(input, if tag & 7 == 1 { 8 } else { 4 })?;
                continue;
            }
            2 => {
                let len = usize::try_from(varint(input)?).map_err(|_| Wire)?;
                Value::Bytes(take(input, len)?)
            }
            3 => {
                // ConsumeFieldValue starts the outer group at depth 10,000
                // and rejects a negative remaining depth. Keep the matching
                // field numbers on the heap instead of recursing on peer data
                // (protobuf-go v1.36.11 encoding/protowire/wire.go:28,113-150).
                const MAX_NESTED_GROUPS: usize = 10_000;
                if groups.len() > MAX_NESTED_GROUPS {
                    return Err(Wire);
                }
                groups.push(number);
                continue;
            }
            4 if groups.pop() == Some(number) => continue,
            _ => return Err(Wire),
        };
        if groups.is_empty() {
            return Ok(Some((number, value)));
        }
    }
    if groups.is_empty() {
        Ok(None)
    } else {
        Err(Wire)
    }
}

fn take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8], DecodeError> {
    let (bytes, rest) = input.split_at_checked(len).ok_or(Wire)?;
    *input = rest;
    Ok(bytes)
}

fn varint(input: &mut &[u8]) -> Result<u64, DecodeError> {
    let mut value = 0;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = input.split_first().ok_or(Wire)?;
        *input = rest;
        // Only the high bit of a uint64 fits in the tenth byte.
        if shift == 63 && byte > 1 {
            return Err(Wire);
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok(value);
        }
    }
    Err(Wire)
}
