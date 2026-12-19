//! Nexus uses Go's MIME rules to pick a Temporal encoding. Parameter
//! values are bytes because a quoted or percent-encoded message type can
//! contain arbitrary octets (common/nexus/payload_serializer.go:52-79 @ v1.32.0).

use std::collections::BTreeMap;

type Parameters = BTreeMap<String, Vec<u8>>;

// Both callers require ASCII after folding. These are the only non-ASCII
// runes Go maps into ASCII. Full Unicode lowercasing adds a combining dot
// to U+0130 (Go 1.26.8 src/strings/strings.go:727-763, src/unicode/letter.go:279-286,
// src/unicode/tables.go:8635,8870 and src/mime/mediatype.go:142-146,239-258).
fn lowercase_mime_name(name: &str) -> String {
    name.chars()
        .map(|ch| match ch {
            'İ' => 'i',
            'K' => 'k',
            _ => ch.to_ascii_lowercase(),
        })
        .collect()
}

/// Parse a bounded Content-Type as Go 1.26.8 does (src/mime/mediatype.go:98-235).
/// Names are lower-case. Invalid syntax and conflicting repetitions reject
/// the whole field, while an undecodable extended value can be absent.
pub fn parse_media_type(value: impl AsRef<[u8]>) -> Option<(String, Parameters)> {
    let value = value.as_ref();
    let base = value.split(|&b| b == b';').next()?;
    let media_type = lowercase_mime_name(std::str::from_utf8(base).ok()?.trim());
    let (_, rest) = token(media_type.as_bytes())?;
    if !rest.is_empty() {
        let (_, rest) = token(rest.strip_prefix(b"/")?)?;
        if !rest.is_empty() {
            return None;
        }
    }

    let mut params = Parameters::new();
    let mut extensions = BTreeMap::<&str, BTreeMap<&str, &[u8]>>::new();
    let mut rest = &value[base.len()..];
    while !rest.is_empty() {
        rest = skip_space(rest.strip_prefix(b";")?);
        if rest.is_empty() {
            break;
        }
        let (name, tail) = token(rest)?;
        let tail = skip_space(skip_space(tail).strip_prefix(b"=")?);
        let (bytes, tail) = if tail.starts_with(b"\"") {
            read_quoted_media_parameter(tail)?
        } else {
            let (text, tail) = token(tail)?;
            (text.as_bytes().to_vec(), tail)
        };
        let name = name.to_ascii_lowercase();
        if params.get(&name).is_some_and(|v| *v != bytes) {
            return None;
        }
        params.insert(name, bytes);
        rest = skip_space(tail);
    }

    // Check duplicates before decoding. A single extended value takes
    // precedence over numbered parts, even when it can't be decoded
    // (src/mime/mediatype.go:175-234 in Go 1.26.8).
    let mut result = Parameters::new();
    for (name, bytes) in &params {
        if let Some((base, suffix)) = name.split_once('*') {
            extensions.entry(base).or_default().insert(suffix, bytes);
        } else {
            result.insert(name.clone(), bytes.clone());
        }
    }
    for (name, parts) in extensions {
        if let Some(value) = extended_value(&parts) {
            result.insert(name.to_owned(), value);
        }
    }
    Some((media_type, result))
}

fn extended_value(parts: &BTreeMap<&str, &[u8]>) -> Option<Vec<u8>> {
    if let Some(value) = parts.get("") {
        return decode_initial(value);
    }
    let mut bytes = Vec::new();
    // A gap ends the sequence. An invalid encoded piece contributes no
    // bytes but still counts as present. Never size a buffer or iterate
    // from a peer-provided index (src/mime/mediatype.go:205-232 in Go 1.26.8).
    for index in 0..parts.len() {
        let key = index.to_string();
        if let Some(value) = parts.get(key.as_str()) {
            bytes.extend_from_slice(value);
        } else if let Some(value) = parts.get(format!("{key}*").as_str()) {
            let decoded = if index == 0 {
                decode_initial(value)
            } else {
                super::decode_percent_bytes(value)
            };
            if let Some(piece) = decoded {
                bytes.extend(piece);
            }
        } else if index == 0 {
            return None;
        } else {
            break;
        }
    }
    Some(bytes)
}

fn decode_initial(value: &[u8]) -> Option<Vec<u8>> {
    // Only a single part or the first encoded part names a charset and
    // language. Go accepts either charset without transcoding the bytes
    // (src/mime/mediatype.go:239-259 in Go 1.26.8).
    let mut fields = value.splitn(3, |&byte| byte == b'\'');
    let charset = lowercase_mime_name(std::str::from_utf8(fields.next()?).ok()?);
    if !matches!(charset.as_str(), "utf-8" | "us-ascii") {
        return None;
    }
    fields.next()?;
    super::decode_percent_bytes(fields.next()?)
}

fn skip_space(mut bytes: &[u8]) -> &[u8] {
    // Go trims Unicode whitespace between tokens. Inspect at most one
    // rune so invalid UTF-8 in a later quoted value cannot affect it.
    while let Some(ch) = bytes[..bytes.len().min(4)]
        .utf8_chunks()
        .next()
        .and_then(|chunk| chunk.valid().chars().next())
    {
        if !ch.is_whitespace() {
            break;
        }
        bytes = &bytes[ch.len_utf8()..];
    }
    bytes
}

fn token(bytes: &[u8]) -> Option<(&str, &[u8])> {
    let end = bytes
        .iter()
        .position(|b| !(0x21..0x7f).contains(b) || special(*b))
        .unwrap_or(bytes.len());
    let (token, tail) = bytes.split_at(end);
    (!token.is_empty()).then(|| {
        (
            std::str::from_utf8(token).expect("MIME tokens are ASCII"),
            tail,
        )
    })
}

fn special(byte: u8) -> bool {
    b"()<>@,;:\\\"/[]?=".contains(&byte)
}

// An unnecessary escape keeps its backslash, so the four bytes of `\xff`
// stay distinct from a raw 0xff (src/mime/mediatype.go:279-316 in Go 1.26.8).
pub(super) fn read_quoted_media_parameter(value: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    let mut rest = value.strip_prefix(b"\"")?;
    let mut bytes = Vec::new();
    while let Some((&byte, tail)) = rest.split_first() {
        rest = tail;
        match byte {
            b'"' => return Some((bytes, rest)),
            b'\r' | b'\n' => return None,
            b'\\' if rest.first().is_some_and(|&next| special(next)) => {
                bytes.push(rest[0]);
                rest = &rest[1..];
            }
            _ => bytes.push(byte),
        }
    }
    None
}
