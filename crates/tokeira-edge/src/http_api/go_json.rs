//! Decode payload data for the HTTP shorthand. Temporal reads json/plain into
//! an interface and json/protobuf into a string-keyed map before writing either
//! (internal/temporalcommonv1/payload_json.go:351-385 @ v1.32.0, API v1.63.5).
//!
//! Syntax errors take precedence over type errors, even a number overflow at
//! the start of a malformed document (Go 1.26.8 encoding/json/decode.go:102-110).
//! The scanner also proves the bounds of every token for the second pass.
//! Both passes and destruction must be safe at Go's full nesting limit.

use std::collections::BTreeMap;

use tokeira_runtime::go_quote::go_quote;

/// The Go type the data is decoded into.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Target {
    /// `interface{}`, for `json/plain` data.
    Any,
    /// `map[string]interface{}`, for `json/protobuf` data.
    Object,
}

// The bound applies to open objects and arrays in one payload, regardless of
// the depth of the enclosing response (Go 1.26.8 encoding/json/scanner.go:148,
// 180-185, 224-227). Store links as indices so even drop needs no recursion.
const MAX_NESTING_DEPTH: usize = 10_000;

/// One value in a validated document. Children refer to positions in the same
/// vector. Object keys compare by decoded UTF-8 bytes and the last duplicate wins.
#[derive(Debug)]
pub(super) enum Node {
    Null,
    Bool(bool),
    Number(f64),
    Text(String),
    Array(Vec<usize>),
    Object(BTreeMap<String, usize>),
}

/// The first node is the root. Return Go's error text on syntax or type failure.
pub(super) fn decode(data: &[u8], target: Target) -> Result<Vec<Node>, String> {
    check_valid(data)?;
    // The data is valid JSON, so its first byte that isn't space names the kind
    // of its top-level value. Go skips a value of the wrong kind whole, so a
    // number inside it is never converted and the kind is the only error.
    if target == Target::Object {
        let kind = match data.iter().find(|byte| !is_space(**byte)) {
            Some(b'[') => Some("array"),
            Some(b'"') => Some("string"),
            Some(b't' | b'f') => Some("bool"),
            Some(b'{' | b'n') => None,
            _ => Some("number"),
        };
        if let Some(kind) = kind {
            return Err(type_error(kind, "map[string]interface {}"));
        }
    }

    let mut nodes = Vec::new();
    let mut parents: Vec<usize> = Vec::new();
    let mut key = None;
    let mut pos = 0;
    while pos < data.len() {
        let byte = data[pos];
        pos += 1;
        let node = match byte {
            b'{' => Node::Object(BTreeMap::new()),
            b'[' => Node::Array(Vec::new()),
            b'}' | b']' => {
                parents.pop();
                continue;
            }
            b'"' => {
                let text = read_string(data, &mut pos);
                if key.is_none()
                    && parents
                        .last()
                        .is_some_and(|&i| matches!(nodes[i], Node::Object(_)))
                {
                    key = Some(text);
                    continue;
                }
                Node::Text(text)
            }
            b'n' => {
                pos += 3;
                Node::Null
            }
            b't' | b'f' => {
                pos += if byte == b't' { 3 } else { 4 };
                Node::Bool(byte == b't')
            }
            b'-' | b'0'..=b'9' => {
                let start = pos - 1;
                while pos < data.len()
                    && matches!(data[pos], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
                {
                    pos += 1;
                }
                // Parse the original digits once. An intermediate JSON number
                // can lose a rounding bit (Go encoding/json/decode.go:838-847).
                let literal =
                    std::str::from_utf8(&data[start..pos]).expect("validated ASCII number");
                let number = literal.parse::<f64>().expect("validated JSON number");
                if !number.is_finite() {
                    return Err(type_error(&format!("number {literal}"), "float64"));
                }
                Node::Number(number)
            }
            _ => continue, // Separators and whitespace were checked in context.
        };
        let index = nodes.len();
        if let Some(&parent) = parents.last() {
            match &mut nodes[parent] {
                Node::Object(fields) => {
                    fields.insert(key.take().expect("validated object key"), index);
                }
                Node::Array(elements) => elements.push(index),
                _ => unreachable!("only containers have children"),
            }
        }
        if matches!(node, Node::Array(_) | Node::Object(_)) {
            parents.push(index);
        }
        nodes.push(node);
    }
    Ok(nodes)
}

fn type_error(value: &str, go_type: &str) -> String {
    format!("json: cannot unmarshal {value} into Go value of type {go_type}")
}

// Only payload data uses encoding/json's replacement rules. A malformed
// multibyte prefix consumes one byte per replacement, and a high surrogate
// consumes the next escape only if they pair (Go 1.26.8 encoding/json/decode.go:
// 1265-1297 and unicode/utf8/utf8.go:157-206).
fn read_string(data: &[u8], pos: &mut usize) -> String {
    let mut text = String::new();
    loop {
        let start = *pos;
        while !matches!(data[*pos], b'"' | b'\\') {
            *pos += 1;
        }
        for chunk in data[start..*pos].utf8_chunks() {
            text.push_str(chunk.valid());
            text.extend(std::iter::repeat_n(
                char::REPLACEMENT_CHARACTER,
                chunk.invalid().len(),
            ));
        }
        *pos += 1;
        if data[*pos - 1] == b'"' {
            return text;
        }
        let escape = data[*pos];
        *pos += 1;
        text.push(match escape {
            b'u' => {
                let first = hex_quad(&data[*pos..*pos + 4]);
                *pos += 4;
                if (0xd800..=0xdbff).contains(&first) && data[*pos..].starts_with(br"\u") {
                    let second = hex_quad(&data[*pos + 2..*pos + 6]);
                    if (0xdc00..=0xdfff).contains(&second) {
                        *pos += 6;
                        char::from_u32(0x10000 + ((first - 0xd800) << 10) + second - 0xdc00)
                            .expect("paired surrogates encode a scalar")
                    } else {
                        char::REPLACEMENT_CHARACTER
                    }
                } else {
                    char::from_u32(first).unwrap_or(char::REPLACEMENT_CHARACTER)
                }
            }
            b'b' => '\u{8}',
            b'f' => '\u{c}',
            b'n' => '\n',
            b'r' => '\r',
            b't' => '\t',
            _ => char::from(escape),
        });
    }
}

fn hex_quad(bytes: &[u8]) -> u32 {
    u32::from_str_radix(std::str::from_utf8(bytes).expect("ASCII escape"), 16)
        .expect("validated hexadecimal escape")
}

fn is_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\r' | b'\n')
}

/// Go's quoting of the byte in a syntax error (`quoteChar`,
/// `src/encoding/json/scanner.go:600-612`): `string(c)` reads the byte as the
/// character with that code, so `0xff` is written as `ÿ`.
fn quote_char(byte: u8) -> String {
    match byte {
        b'\'' => r"'\''".to_owned(),
        b'"' => "'\"'".to_owned(),
        _ => {
            let quoted = go_quote(&char::from(byte).to_string());
            format!("'{}'", &quoted[1..quoted.len() - 1])
        }
    }
}

fn syntax_error(byte: u8, context: &str) -> String {
    format!("invalid character {} {context}", quote_char(byte))
}

#[derive(Clone, Copy, Debug)]
enum Step {
    BeginValueOrEmpty,
    BeginValue,
    BeginStringOrEmpty,
    BeginString,
    EndValue,
    EndTop,
    InString,
    InStringEscape,
    InStringEscapeHex(u8),
    Negative,
    Digits,
    Zero,
    Dot,
    Fraction,
    Exponent,
    ExponentSign,
    ExponentDigits,
    Literal(&'static [u8], usize),
}

#[derive(Clone, Copy, Debug)]
enum Parse {
    ObjectKey,
    ObjectValue,
    ArrayValue,
}

#[derive(Debug)]
struct Scanner {
    step: Step,
    stack: Vec<Parse>,
    end_top: bool,
}

/// Walk `data` as Go's `checkValid` does and return its error text.
fn check_valid(data: &[u8]) -> Result<(), String> {
    let mut scanner = Scanner {
        step: Step::BeginValue,
        stack: Vec::new(),
        end_top: false,
    };
    for byte in data {
        scanner.step(*byte)?;
    }
    if scanner.end_top {
        return Ok(());
    }
    // At the end Go feeds one space, which ends a number or reports the state
    // a space is invalid in, such as `invalid character ' ' in numeric
    // literal` for the data `-`.
    scanner.step(b' ')?;
    if scanner.end_top {
        Ok(())
    } else {
        Err("unexpected end of JSON input".to_owned())
    }
}

impl Scanner {
    fn step(&mut self, byte: u8) -> Result<(), String> {
        match self.step {
            Step::BeginValueOrEmpty => {
                if is_space(byte) {
                    Ok(())
                } else if byte == b']' {
                    self.end_value(byte)
                } else {
                    self.begin_value(byte)
                }
            }
            Step::BeginValue => self.begin_value(byte),
            Step::BeginStringOrEmpty => {
                if is_space(byte) {
                    Ok(())
                } else if byte == b'}' {
                    if let Some(top) = self.stack.last_mut() {
                        *top = Parse::ObjectValue;
                    }
                    self.end_value(byte)
                } else {
                    self.begin_string(byte)
                }
            }
            Step::BeginString => self.begin_string(byte),
            Step::EndValue => self.end_value(byte),
            // Go records this error and reports it at the next byte or at the
            // end, so reporting it now gives the same text.
            Step::EndTop if is_space(byte) => Ok(()),
            Step::EndTop => Err(syntax_error(byte, "after top-level value")),
            Step::InString => {
                match byte {
                    b'"' => self.step = Step::EndValue,
                    b'\\' => self.step = Step::InStringEscape,
                    0..0x20 => return Err(syntax_error(byte, "in string literal")),
                    _ => {}
                }
                Ok(())
            }
            Step::InStringEscape => match byte {
                b'b' | b'f' | b'n' | b'r' | b't' | b'\\' | b'/' | b'"' => {
                    self.step = Step::InString;
                    Ok(())
                }
                b'u' => {
                    self.step = Step::InStringEscapeHex(0);
                    Ok(())
                }
                _ => Err(syntax_error(byte, "in string escape code")),
            },
            Step::InStringEscapeHex(seen) => {
                if !byte.is_ascii_hexdigit() {
                    return Err(syntax_error(byte, "in \\u hexadecimal character escape"));
                }
                self.step = if seen == 3 {
                    Step::InString
                } else {
                    Step::InStringEscapeHex(seen + 1)
                };
                Ok(())
            }
            Step::Negative => match byte {
                b'0' => {
                    self.step = Step::Zero;
                    Ok(())
                }
                b'1'..=b'9' => {
                    self.step = Step::Digits;
                    Ok(())
                }
                _ => Err(syntax_error(byte, "in numeric literal")),
            },
            Step::Digits if byte.is_ascii_digit() => Ok(()),
            Step::Digits | Step::Zero => match byte {
                b'.' => {
                    self.step = Step::Dot;
                    Ok(())
                }
                b'e' | b'E' => {
                    self.step = Step::Exponent;
                    Ok(())
                }
                _ => self.end_value(byte),
            },
            Step::Dot if byte.is_ascii_digit() => {
                self.step = Step::Fraction;
                Ok(())
            }
            Step::Dot => Err(syntax_error(byte, "after decimal point in numeric literal")),
            Step::Fraction => match byte {
                b'0'..=b'9' => Ok(()),
                b'e' | b'E' => {
                    self.step = Step::Exponent;
                    Ok(())
                }
                _ => self.end_value(byte),
            },
            Step::Exponent if matches!(byte, b'+' | b'-') => {
                self.step = Step::ExponentSign;
                Ok(())
            }
            Step::Exponent | Step::ExponentSign if byte.is_ascii_digit() => {
                self.step = Step::ExponentDigits;
                Ok(())
            }
            Step::Exponent | Step::ExponentSign => {
                Err(syntax_error(byte, "in exponent of numeric literal"))
            }
            Step::ExponentDigits if byte.is_ascii_digit() => Ok(()),
            Step::ExponentDigits => self.end_value(byte),
            Step::Literal(word, next) => {
                let expected = word[next];
                if byte != expected {
                    let word = String::from_utf8_lossy(word);
                    let expected = char::from(expected);
                    return Err(syntax_error(
                        byte,
                        &format!("in literal {word} (expecting '{expected}')"),
                    ));
                }
                self.step = if next + 1 == word.len() {
                    Step::EndValue
                } else {
                    Step::Literal(word, next + 1)
                };
                Ok(())
            }
        }
    }

    fn begin_value(&mut self, byte: u8) -> Result<(), String> {
        self.step = match byte {
            _ if is_space(byte) => return Ok(()),
            b'{' => {
                self.step = Step::BeginStringOrEmpty;
                return self.push(byte, Parse::ObjectKey);
            }
            b'[' => {
                self.step = Step::BeginValueOrEmpty;
                return self.push(byte, Parse::ArrayValue);
            }
            b'"' => Step::InString,
            b'-' => Step::Negative,
            b'0' => Step::Zero,
            b'1'..=b'9' => Step::Digits,
            b't' => Step::Literal(b"true", 1),
            b'f' => Step::Literal(b"false", 1),
            b'n' => Step::Literal(b"null", 1),
            _ => return Err(syntax_error(byte, "looking for beginning of value")),
        };
        Ok(())
    }

    fn begin_string(&mut self, byte: u8) -> Result<(), String> {
        match byte {
            _ if is_space(byte) => Ok(()),
            b'"' => {
                self.step = Step::InString;
                Ok(())
            }
            _ => Err(syntax_error(
                byte,
                "looking for beginning of object key string",
            )),
        }
    }

    fn push(&mut self, byte: u8, parse: Parse) -> Result<(), String> {
        self.stack.push(parse);
        if self.stack.len() > MAX_NESTING_DEPTH {
            return Err(syntax_error(byte, "exceeded max depth"));
        }
        Ok(())
    }

    fn pop(&mut self) {
        self.stack.pop();
        if self.stack.is_empty() {
            self.step = Step::EndTop;
            self.end_top = true;
        } else {
            self.step = Step::EndValue;
        }
    }

    fn end_value(&mut self, byte: u8) -> Result<(), String> {
        let Some(top) = self.stack.last_mut() else {
            self.step = Step::EndTop;
            self.end_top = true;
            return self.step(byte);
        };
        if is_space(byte) {
            self.step = Step::EndValue;
            return Ok(());
        }
        match (*top, byte) {
            (Parse::ObjectKey, b':') => {
                *top = Parse::ObjectValue;
                self.step = Step::BeginValue;
            }
            (Parse::ObjectKey, _) => return Err(syntax_error(byte, "after object key")),
            (Parse::ObjectValue, b',') => {
                *top = Parse::ObjectKey;
                self.step = Step::BeginString;
            }
            (Parse::ObjectValue, b'}') | (Parse::ArrayValue, b']') => self.pop(),
            (Parse::ObjectValue, _) => {
                return Err(syntax_error(byte, "after object key:value pair"));
            }
            (Parse::ArrayValue, b',') => self.step = Step::BeginValue,
            (Parse::ArrayValue, _) => return Err(syntax_error(byte, "after array element")),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unmarshal_error(data: &[u8], target: Target) -> Option<String> {
        decode(data, target).err()
    }

    // Each expectation is the text Go 1.26.8's `json.Unmarshal` returns for the
    // input, read from `src/encoding/json/scanner.go` and `decode.go`.
    #[test]
    fn syntax_errors_carry_go_text() {
        for (data, expected) in [
            (&b""[..], "unexpected end of JSON input"),
            (b"   ", "unexpected end of JSON input"),
            (b"{\"a\":", "unexpected end of JSON input"),
            (b"\"abc", "unexpected end of JSON input"),
            (b"-", "invalid character ' ' in numeric literal"),
            (
                b"1.",
                "invalid character ' ' after decimal point in numeric literal",
            ),
            (
                b"1e",
                "invalid character ' ' in exponent of numeric literal",
            ),
            (
                b"nul",
                "invalid character ' ' in literal null (expecting 'l')",
            ),
            (
                b"not json",
                "invalid character 'o' in literal null (expecting 'u')",
            ),
            (
                b"hello",
                "invalid character 'h' looking for beginning of value",
            ),
            (
                b"{oops}",
                "invalid character 'o' looking for beginning of object key string",
            ),
            (b"{\"a\" 1}", "invalid character '1' after object key"),
            (
                b"{\"a\":1 2}",
                "invalid character '2' after object key:value pair",
            ),
            (b"[1 2]", "invalid character '2' after array element"),
            (b"1 2", "invalid character '2' after top-level value"),
            (b"{}x", "invalid character 'x' after top-level value"),
            (
                b"tx",
                "invalid character 'x' in literal true (expecting 'r')",
            ),
            (
                b"fals",
                "invalid character ' ' in literal false (expecting 'e')",
            ),
            (b"\"\\q\"", "invalid character 'q' in string escape code"),
            (
                b"\"\\u12g4\"",
                "invalid character 'g' in \\u hexadecimal character escape",
            ),
            (b"\"a\nb\"", "invalid character '\\n' in string literal"),
            (
                b"'a'",
                "invalid character '\\'' looking for beginning of value",
            ),
            (
                b"[\"a\",]",
                "invalid character ']' looking for beginning of value",
            ),
            (
                b"\xff",
                "invalid character 'ÿ' looking for beginning of value",
            ),
            (
                b"\x80",
                "invalid character '\\u0080' looking for beginning of value",
            ),
            (
                b"\x7f",
                "invalid character '\\x7f' looking for beginning of value",
            ),
            (
                b"\\",
                "invalid character '\\\\' looking for beginning of value",
            ),
        ] {
            assert_eq!(
                unmarshal_error(data, Target::Any).as_deref(),
                Some(expected),
                "{data:?}"
            );
        }
    }

    #[test]
    fn valid_data_has_no_error() {
        for data in [
            &b"null"[..],
            b" 1 ",
            b"-0.5e+10",
            b"[]",
            b"[[], {}]",
            b"{\"a\":[1,\"\\u00e9\",true,false,null]}",
            b"\"\xff\"",
            b"1e-400",
        ] {
            assert_eq!(unmarshal_error(data, Target::Any), None, "{data:?}");
        }
    }

    #[test]
    fn a_value_that_is_not_an_object_names_its_kind() {
        for (data, kind) in [
            (&b"[1]"[..], "array"),
            (b" \"a\"", "string"),
            (b"1e400", "number"),
            (b"true", "bool"),
        ] {
            assert_eq!(
                unmarshal_error(data, Target::Object),
                Some(format!(
                    "json: cannot unmarshal {kind} into Go value of type map[string]interface {{}}"
                ))
            );
        }
        assert_eq!(unmarshal_error(b"null", Target::Object), None);
        assert_eq!(unmarshal_error(b"{}", Target::Object), None);
    }

    #[test]
    fn a_number_too_large_for_a_float64_is_named() {
        assert_eq!(
            unmarshal_error(b"{\"a\":\"1e999\",\"b\":[1,-1e400,2e400]}", Target::Object).as_deref(),
            Some("json: cannot unmarshal number -1e400 into Go value of type float64")
        );
        assert_eq!(
            unmarshal_error(b"1E309", Target::Any).as_deref(),
            Some("json: cannot unmarshal number 1E309 into Go value of type float64")
        );
    }

    #[test]
    fn nesting_past_go_bound_fails() {
        let deep = "[".repeat(MAX_NESTING_DEPTH + 1);
        assert_eq!(
            unmarshal_error(deep.as_bytes(), Target::Any).as_deref(),
            Some("invalid character '[' exceeded max depth")
        );
        let ok = format!(
            "{}{}",
            "[".repeat(MAX_NESTING_DEPTH),
            "]".repeat(MAX_NESTING_DEPTH)
        );
        assert_eq!(unmarshal_error(ok.as_bytes(), Target::Any), None);
    }
}
